"""Task 1: block table and DataNode failure timeline from the saved HDFS command outputs.

Run inside the spark container after the commands of INSTRUCTIONS.md, section 5:

    docker compose exec spark python work/task1_hdfs.py

Inputs (written by those commands into ./data, which the NameNode sees as /data-local):
    data/fsck_64m.txt          hdfs fsck /raw/one_month.csv -files -blocks -locations
    data/fsck_128m.txt         hdfs fsck /raw/one_month_128m.csv -files -blocks -locations
    data/dfsadmin_report.txt   hdfs dfsadmin -report        (maps DataNode IP -> hostname; optional)
    data/failure_timeline.log  the 10-second status loop of section 5.2, with EVENT lines

Outputs (results/):
    hdfs_blocks.csv            one row per block: file, block size, length, replicas, DataNodes
    hdfs_blocks_summary.csv    per file: size, blocks actual vs ceil(size / blocksize), last block, replicas per DataNode
    failure_timeline.csv       one row per sample: seconds since the stop, live/dead DataNodes, under/over-replicated blocks
    failure_milestones.json    stop, marked dead, under-replicated appear / back to 0, node returned, over-replicated gone
    chart_failure_timeline.png the timeline chart for the report
"""
import json
import math
import re
import sys
from pathlib import Path

HOME = Path.home()
DATA = HOME / 'data'
RESULTS = HOME / 'results'

# dfs.namenode.heartbeat.recheck-interval and dfs.heartbeat.interval from ./config
RECHECK_S, HEARTBEAT_S = 30, 3
T_DEAD_S = 2 * RECHECK_S + 10 * HEARTBEAT_S          # 90 s


# ----------------------------------------------------------------------------- blocks
def datanode_names(report_txt):
    # 'Name: 172.18.0.4:9866 (bigdata-datanode1-1.bigdata_default)' + 'Hostname: datanode1' -> {ip: datanode1}
    names, ip = {}, None
    for line in report_txt.splitlines():
        m = re.match(r'\s*Name:\s*([\d.]+):\d+', line)
        if m:
            ip = m.group(1)
            continue
        m = re.match(r'\s*Hostname:\s*(\S+)', line)
        if m and ip:
            names[ip] = m.group(1)
            ip = None
    return names


def parse_fsck(txt, names):
    head = re.search(r'^(\S+)\s+(\d+) bytes,.*?replication=(\d+),\s*(\d+) block\(s\)', txt, re.M)
    if not head:
        raise ValueError('no "<file> <n> bytes, ... block(s)" line: was fsck run with -files -blocks -locations?')
    path, size, repl, nblocks = head.group(1), int(head.group(2)), int(head.group(3)), int(head.group(4))
    blocks = []
    for m in re.finditer(r'^(\d+)\.\s+(\S+)\s+len=(\d+)\s+Live_repl=(\d+)(.*)$', txt, re.M):
        ips = re.findall(r'DatanodeInfoWithStorage\[([\d.]+):\d+', m.group(5))
        blocks.append(dict(index=int(m.group(1)), block=m.group(2).split(':')[-1], length=int(m.group(3)),
                           live_replicas=int(m.group(4)), datanodes=[names.get(ip, ip) for ip in ips]))
    if len(blocks) != nblocks:
        print(f'  note: header says {nblocks} blocks, parsed {len(blocks)} block lines')
    return dict(path=path, size=size, replication=repl, blocks=blocks)


def block_tables():
    import pandas as pd
    report = DATA / 'dfsadmin_report.txt'
    names = datanode_names(report.read_text()) if report.exists() else {}
    rows, summary = [], []
    for fname, bs in (('fsck_64m.txt', 64 * 2**20), ('fsck_128m.txt', 128 * 2**20)):
        f = DATA / fname
        if not f.exists():
            print(f'missing {f}, skipped')
            continue
        r = parse_fsck(f.read_text(), names)
        per_dn = {}
        for b in r['blocks']:
            rows.append(dict(file=r['path'], blocksize_mb=bs // 2**20, index=b['index'], block=b['block'],
                             length_mb=round(b['length'] / 2**20, 2), live_replicas=b['live_replicas'],
                             datanodes=' '.join(b['datanodes'])))
            for dn in b['datanodes']:
                per_dn[dn] = per_dn.get(dn, 0) + 1
        last = r['blocks'][-1]['length'] if r['blocks'] else 0
        summary.append(dict(file=r['path'], size_mb=round(r['size'] / 2**20, 1), blocksize_mb=bs // 2**20,
                            blocks_actual=len(r['blocks']), blocks_expected=math.ceil(r['size'] / bs),
                            last_block_mb=round(last / 2**20, 1), replication=r['replication'],
                            replicas_total=sum(b['live_replicas'] for b in r['blocks']),
                            replicas_per_datanode=json.dumps(dict(sorted(per_dn.items())))))
    if rows:
        pd.DataFrame(rows).to_csv(RESULTS / 'hdfs_blocks.csv', index=False)
        s = pd.DataFrame(summary)
        s.to_csv(RESULTS / 'hdfs_blocks_summary.csv', index=False)
        print(s.to_string(index=False))
        for _, x in s.iterrows():
            ok = 'matches' if x.blocks_actual == x.blocks_expected else 'DOES NOT match'
            print(f'{x.file}: {x.blocks_actual} blocks of {x.blocksize_mb} MB, ceil({x.size_mb} / {x.blocksize_mb}) = '
                  f'{x.blocks_expected} ({ok}); last block {x.last_block_mb} MB')


# ----------------------------------------------------------------------------- failure timeline
def parse_timeline(txt):
    # Samples start with an HH:MM:SS line; EVENT lines: 'EVENT <text> HH:MM:SS' (written with date +%T).
    samples, events, cur, day = [], [], None, 0
    last_t = None

    def secs(hms):
        nonlocal day, last_t
        h, m, s = map(int, hms.split(':'))
        t = h * 3600 + m * 60 + s + day
        if last_t is not None and t < last_t - 3600:      # passed midnight
            day += 86400
            t += 86400
        last_t = t
        return t

    for line in txt.splitlines():
        line = line.strip()
        if not line:
            continue
        m = re.match(r'^EVENT\s+(.*?)\s+(\d{1,2}:\d{2}:\d{2})$', line)
        if m:
            events.append(dict(t=secs(m.group(2)), clock=m.group(2), text=m.group(1)))
            continue
        if re.match(r'^\d{1,2}:\d{2}:\d{2}$', line):
            cur = dict(t=secs(line), clock=line, live=None, dead=0, under=None, over=None, missing=None)
            samples.append(cur)
            continue
        if cur is None:
            continue
        for key, pat in (('live', r'Live datanodes \((\d+)\)'), ('dead', r'Dead datanodes \((\d+)\)'),
                         ('under', r'Under-replicated blocks:\s*(\d+)'), ('over', r'Over-replicated blocks:\s*(\d+)'),
                         ('missing', r'Missing blocks:\s*(\d+)')):
            m = re.search(pat, line, re.I)
            if m and (cur[key] is None or key in ('live', 'dead')):   # first match: the "Replicated Blocks" section
                cur[key] = int(m.group(1))
    return samples, events


def milestones(samples, events):
    def first(cond, after):
        return next((s for s in samples if s['t'] >= after and cond(s)), None)

    stop = next((e for e in events if 'stop' in e['text'].lower()), None)
    start = next((e for e in events if 'start' in e['text'].lower()), None)
    t0 = stop['t'] if stop else samples[0]['t']
    out = dict(theory_t_dead_s=T_DEAD_S, stop_clock=stop['clock'] if stop else None,
               start_clock=start['clock'] if start else None, sample_period_note='samples every ~10 s: '
               'every moment below is accurate to about one sample period')
    dead = first(lambda s: (s['dead'] or 0) > 0, t0)
    under = first(lambda s: (s['under'] or 0) > 0, t0)
    under0 = first(lambda s: s['under'] == 0, under['t']) if under else None
    out.update(marked_dead_after_s=dead['t'] - t0 if dead else None,
               under_replicated_first_after_s=under['t'] - t0 if under else None,
               under_replicated_peak=max((s['under'] or 0) for s in samples),
               rereplication_done_after_s=under0['t'] - t0 if under0 else None,
               missing_blocks_max=max((s['missing'] or 0) for s in samples))
    if start:
        back = first(lambda s: (s['dead'] or 0) == 0 and (s['live'] or 0) >= 3, start['t'])
        over = first(lambda s: (s['over'] or 0) > 0, start['t'])
        over0 = first(lambda s: s['over'] == 0, over['t']) if over else None
        out.update(node_returned_after_s=start['t'] - t0,
                   live_again_after_s=back['t'] - t0 if back else None,
                   over_replicated_first_after_s=over['t'] - t0 if over else None,
                   over_replicated_peak=max((s['over'] or 0) for s in samples if s['t'] >= start['t']),
                   over_replicated_gone_after_s=over0['t'] - t0 if over0 else None)
    out['events'] = [dict(after_s=e['t'] - t0, clock=e['clock'], text=e['text']) for e in events]
    return t0, out


def timeline():
    import pandas as pd
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import logging
    logging.getLogger('matplotlib.font_manager').setLevel(logging.ERROR)

    f = DATA / 'failure_timeline.log'
    if not f.exists():
        print(f'missing {f}, skipped')
        return
    samples, events = parse_timeline(f.read_text())
    if not samples:
        print('no samples in the log')
        return
    t0, ms = milestones(samples, events)
    df = pd.DataFrame(samples)
    df.insert(0, 'after_stop_s', df['t'] - t0)
    df.drop(columns='t').to_csv(RESULTS / 'failure_timeline.csv', index=False)
    (RESULTS / 'failure_milestones.json').write_text(json.dumps(ms, indent=1))
    print(json.dumps({k: v for k, v in ms.items() if k != 'events'}, indent=1))

    SURFACE, INK, INK2, GRID, AXIS = '#ffffff', '#191919', '#666666', '#e7e7e7', '#c2c2c2'
    C_LIVE, C_UNDER, C_OVER = '#257de0', '#f47230', '#00b894'
    plt.rcParams['font.family'] = ['Segoe UI', 'DejaVu Sans', 'sans-serif']
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(11, 6.2), sharex=True, facecolor=SURFACE,
                                 gridspec_kw=dict(height_ratios=[1, 2]))
    x = df['after_stop_s']
    a1.step(x, df['live'], where='post', color=C_LIVE, linewidth=2)
    a1.set_ylim(0, 3.6)
    a1.set_yticks([0, 1, 2, 3])
    a1.set_ylabel('live DataNodes', color=INK2, fontsize=9)
    a2.step(x, df['under'], where='post', color=C_UNDER, linewidth=2, label='under-replicated blocks')
    a2.step(x, df['over'], where='post', color=C_OVER, linewidth=2, label='over-replicated blocks')
    a2.set_ylabel('blocks', color=INK2, fontsize=9)
    a2.set_xlabel('seconds since datanode2 was stopped (samples every ~10 s)', color=INK2, fontsize=9)
    fig.legend(handles=a2.get_lines()[:2], frameon=False, fontsize=9, labelcolor=INK2, ncol=2,
               loc='upper right', bbox_to_anchor=(0.98, 0.95))
    for ax in (a1, a2):
        ax.set_facecolor(SURFACE)
        ax.grid(axis='y', color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        for s in ('top', 'right'):
            ax.spines[s].set_visible(False)
        for s in ('left', 'bottom'):
            ax.spines[s].set_color(AXIS)
        ax.tick_params(colors=INK2, labelsize=8.5, length=0)
    marks = [(0, 'node stopped')]
    for key, label in (('marked_dead_after_s', 'marked dead'), ('rereplication_done_after_s', 're-replication done'),
                       ('node_returned_after_s', 'node started'),
                       ('over_replicated_gone_after_s', 'excess replicas removed')):
        if ms.get(key) is not None:
            marks.append((ms[key], label))
    top = max(a2.get_ylim()[1], 1)
    a2.set_ylim(0, top * 1.25)
    xmax = x.max()
    for i, (t, label) in enumerate(marks):
        for ax in (a1, a2):
            ax.axvline(t, color=INK2, linewidth=0.8, linestyle='--')
        right = t > 0.8 * xmax                               # keep labels near the right edge inside the plot
        a2.text(t, top * (1.22 - 0.13 * (i % 2)), (f'{label} \n{t:.0f} s ' if right else f' {label}\n {t:.0f} s'),
                fontsize=8, color=INK, va='top', ha='right' if right else 'left')
    a1.axvline(T_DEAD_S, color=C_LIVE, linewidth=0.8, linestyle=':')
    a1.text(T_DEAD_S, 3.25, f' theory: dead after {T_DEAD_S} s', fontsize=8, color=INK2)
    fig.text(0.012, 0.975, 'DataNode failure and recovery (HDFS, replication 2)', fontsize=13, fontweight='bold',
             color=INK, ha='left', va='top')
    fig.text(0.012, 0.935, f'T_dead = 2 x {RECHECK_S} s + 10 x {HEARTBEAT_S} s = {T_DEAD_S} s; '
             f'measured: marked dead after {ms.get("marked_dead_after_s")} s', fontsize=9.5, color=INK2,
             ha='left', va='top')
    fig.subplots_adjust(top=0.87, bottom=0.09, left=0.07, right=0.98, hspace=0.12)
    fig.savefig(RESULTS / 'chart_failure_timeline.png', dpi=160, facecolor=SURFACE)
    print('saved', RESULTS / 'chart_failure_timeline.png')


if __name__ == '__main__':
    if len(sys.argv) > 1:                    # optional: other data / results folders (for testing)
        DATA, RESULTS = Path(sys.argv[1]), Path(sys.argv[2])
    RESULTS.mkdir(parents=True, exist_ok=True)
    print('== blocks')
    block_tables()
    print('\n== failure timeline')
    timeline()
