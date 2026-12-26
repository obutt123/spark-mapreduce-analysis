# MapReduce & Spark Notes

## Set vs Bag (Multiset)
- **Set**: distinct elements only (no duplicates).
- **Bag (multiset)**: allows duplicates; multiplicity matters.

## Theta Join \(R(A,B) \bowtie_{B < C} S(C,D)\)
For sets \(R\) and \(S\), returns all tuples \((a,b,c,d)\) with \((a,b)\in R\), \((c,d)\in S\), and \(b < c\). Output schema: \((A,B,C,D)\), no duplicates.

### MapReduce Implementation
- **Map**: emit `(1, ('R', a, b))` for each tuple in \(R\), and `(1, ('S', c, d))` for each tuple in \(S\).
- **Shuffle**: all records go to one reducer under key `1`.
- **Reduce**: split into \(R\)-list and \(S\)-list; for every pair with \(b < c\), output `(a, b, c, d)`.

## Monte Carlo \(\pi\) Estimation
- Generate random points \((x,y) \in [-1,1]^2\).
- Count points inside unit circle \(x^2+y^2 < 1\).
- Estimate: \(\pi \approx 4 \times \frac{\text{inside}}{\text{total}}\).
- `sc.parallelize(iterable, partitions)` creates an RDD from a local collection split across partitions.
- The mapper returns `1` or `0` (plain integers, not key-value pairs). More samples reduce variance; fewer samples increase error.

## Word Count Mapper / Reducer
- **Mapper**: cleans punctuation, lowercases, splits into words, emits `(word, 1)`.
- **Reducer**: `reduceByKey(lambda a, b: a + b)` sums counts per word, emitting `(word, total_count)`.