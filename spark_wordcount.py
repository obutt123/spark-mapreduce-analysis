"""PySpark MapReduce word frequency comparison between two text documents."""

import os
import re

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from pyspark import SparkContext

os.makedirs("assets", exist_ok=True)
FILE1 = "data/anabasis_alexander.txt"
FILE2 = "data/thuvia_martian.txt"


def clean_word(word):
    return re.sub(r"[^a-zA-Z']", "", word.lower())


def top_words(sc, file_path, k=10):
    lines = sc.textFile(file_path)
    words = (
        lines.flatMap(lambda line: line.split())
        .map(clean_word)
        .filter(lambda w: w != "" and len(w) > 1)
    )
    counts = words.map(lambda w: (w, 1)).reduceByKey(lambda a, b: a + b)
    top_k = (
        counts.map(lambda kv: (kv[1], kv[0]))
        .sortByKey(ascending=False)
        .map(lambda kv: (kv[1], kv[0]))
        .take(k)
    )
    return top_k


def plot_bar(data, title, filename):
    words = [w for w, _ in data]
    counts = [c for _, c in data]
    plt.figure(figsize=(10, 6))
    bars = plt.bar(words, counts, color="skyblue", edgecolor="steelblue")
    for bar, count in zip(bars, counts):
        plt.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + max(counts) * 0.01,
                 str(count), ha="center", va="bottom", fontsize=9)
    plt.title(title)
    plt.xlabel("Words")
    plt.ylabel("Frequency")
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(filename, dpi=150)
    plt.close()


def main():
    sc = SparkContext("local", "WordCountCompare")
    sc.setLogLevel("ERROR")

    top1 = top_words(sc, FILE1)
    top2 = top_words(sc, FILE2)

    plot_bar(top1, "Top 10 Words — Document 1", "assets/top10_anabasis.png")
    plot_bar(top2, "Top 10 Words — Document 2", "assets/top10_thuvia.png")

    words_list = sorted({w for w, _ in top1} | {w for w, _ in top2})
    d1, d2 = dict(top1), dict(top2)
    c1 = [d1.get(w, 0) for w in words_list]
    c2 = [d2.get(w, 0) for w in words_list]

    # Grouped bar chart
    x = np.arange(len(words_list))
    width = 0.35
    fig, ax = plt.subplots(figsize=(12, 6))
    ax.bar(x - width / 2, c1, width, label="Document 1", color="steelblue")
    ax.bar(x + width / 2, c2, width, label="Document 2", color="salmon")
    ax.set_xlabel("Words")
    ax.set_ylabel("Frequency")
    ax.set_title("Comparison of Top-10 Word Frequencies")
    ax.set_xticks(x)
    ax.set_xticklabels(words_list, rotation=45, ha="right")
    ax.legend()
    plt.tight_layout()
    plt.savefig("assets/comparison_grouped_bar.png", dpi=150)
    plt.close()

    # Scatter plot
    plt.figure(figsize=(8, 8))
    plt.scatter(c1, c2, color="purple")
    for w, xval, yval in zip(words_list, c1, c2):
        plt.annotate(w, (xval, yval), fontsize=9)
    plt.xlabel("Frequency in Document 1")
    plt.ylabel("Frequency in Document 2")
    plt.title("Scatter Plot: Word Frequency Comparison")
    plt.grid(True)
    plt.tight_layout()
    plt.savefig("assets/comparison_scatter.png", dpi=150)
    plt.close()

    sc.stop()


if __name__ == "__main__":
    main()