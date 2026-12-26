# Spark MapReduce Analysis

PySpark implementation of MapReduce word-frequency counting and comparison across two text documents, plus notes on core MapReduce operations and Monte Carlo \(\pi\) estimation.

## Features

- Word cleaning (lowercase, punctuation/digit removal, empty/short-word filtering)
- MapReduce `(word, 1)` → `reduceByKey` frequency counting
- Top-10 frequent words per document
- Grouped bar chart and scatter plot comparing word frequencies across both documents
- Theory notes on Set vs Bag, theta join in MapReduce, and Monte Carlo \(\pi\)

## Files

- `spark_wordcount.py` — PySpark word count + plotting
- `MAPREDUCE_NOTES.md` — MapReduce concepts and implementations
- `data/` — two Gutenberg text files
- `assets/` — generated charts

## Datasets
- `data/anabasis_alexander.txt` — *The Anabasis of Alexander*
- `data/thuvia_martian.txt` — *Thuvia, Maid of Mars*

## Run

```bash
pip install -r requirements.txt
python spark_wordcount.py