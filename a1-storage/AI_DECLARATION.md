# AI Declaration

Practical Assignment No. 1, variant 3. Required by the syllabus AI Policy (assignment, Section 4).

**All numerical results in the report and in `results/` come from our own experiments.** No measurement was produced,
estimated or completed by an AI tool. Where a draft written with AI help contained a number, it was a placeholder
(`⟨...⟩`) that we replaced with a measured value.

*(Each participant fills in their own part. Delete the hints in italics before submission.)*

---

## Participant A: ⟨name⟩

**Tools.** ⟨tool, model, how it was used (chat / IDE / agent)⟩

**What for, with example prompts.**

* ⟨task⟩: "⟨prompt⟩"

**Code and text produced with AI help.** ⟨files / sections⟩

**How the results were checked.** ⟨...⟩

**Done independently.** ⟨...⟩

---

## Participant B: ⟨name⟩

**Tools.** Claude Code (Anthropic, model Claude Opus 5.5), used as an agent in the terminal with access to a local clone
of this repository.

**What for, with example prompts** (the prompts were in Russian, translated here):

* Reading the assignment PDF and the whole repository, and doing part B: "Here you are person B, please read the
  whole repo and do it."
* Planning the remaining work: "Check the repo: what is left for us to do?"
* Finishing the missing pieces of the shared work: "Check whether it was pushed and do everything there."

**Code and text produced with AI help.**

* `notebooks/03_queries_partitioning.ipynb`: entirely. It covers Q1-Q3 benchmark procedure, read metrics from the
  Spark REST API, answer consistency check, Table 7, charts, partitioning experiment, ZSTD level experiment and
  5V numbers.
* `notebooks/task1_hdfs.py`: the parser of `hdfs fsck` / `dfsadmin` outputs and of the failure log, the block table
  and the failure timeline chart.
* `report_drafts/B_report_sections.md`, `report_drafts/A_report_sections.md`: report drafts with placeholders for all
  numbers; `report_drafts/B_defense_ru.md`: notes for the oral defense.
* `INSTRUCTIONS.md`: description of notebook 03, the order of work for A and B, and the commands of Task 1
  (saving outputs, `EVENT` lines in the failure log).

**How the results were checked.**

* The AI ran notebook 03 end to end, locally, on a **synthetic** taxi-like dataset (600,000 rows) with PySpark 4.0.1,
  with local folders in place of HDFS and S3. It checked that every cell runs, that re-running skips finished
  measurements, that the partition plans show `PartitionFilters`, and that all formats return the same Q2/Q3
  answers. These synthetic numbers are not used anywhere in the report.
* The test exposed two facts that we kept in the notebook: Spark 4.0.1 cannot write CSV with zstd
  (`CODEC_NOT_AVAILABLE`), and the ORC reader does not report its input bytes to Spark. The notebook therefore shows
  "not reported" for ORC instead of a false 0 MB.
* `task1_hdfs.py` was tested on synthetic files in the Hadoop 3.x output format with known answers, including a log
  that crosses midnight.
* On the real cluster: ⟨what we checked ourselves: re-ran cells, compared numbers with the Spark UI, read the plans,
  checked the answers table, ...⟩

**Done independently.** ⟨running the environment and all experiments, Spark UI screenshots, choosing and checking
every number in the report, writing the final text, ...⟩
