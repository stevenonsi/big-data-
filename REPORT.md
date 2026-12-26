# Managing and Modelling Big Data – Assignment 2: Results

**Dataset:** Wikimedia page view statistics, 1 January 2016, 00:00–01:00 (`pagecounts-20160101-000000_parsed.out`)
**Lines:** 3,324,129. **Valid:** 3,324,031. **Malformed:** 98 (lines with an empty title, which have only 3 fields).
**Environment:** PySpark 4.3.0, `local[*]`, Windows 11, Python 3.12, Java 21.

Each query is implemented with MapReduce and with a loop. Time is measured with `time.perf_counter()`, and Spark start-up time is excluded.

---

## Q1 – Minimum, maximum and average page size (Person 1)

**MapReduce:** each size is mapped to `(size, size, size, 1)`. The tuples are reduced with `(min, max, sum, sum)`, and then `average = sum / count`.
**Loop:** `collect()` brings the sizes to the driver. One `for` loop then updates `min`, `max`, `sum` and `count`.

| | MapReduce | Loop |
|---|---|---|
| Minimum page size | 0 bytes | 0 bytes |
| Maximum page size | 141,180,155,987 bytes | 141,180,155,987 bytes |
| Average page size | 132,215.62 bytes | 132,215.62 bytes |
| Time (one run) | 17.86 s | 14.37 s |

- Both methods give the same result.
- The maximum is the row `en.mw en`, which is the total for the English mobile site.
- The times change from run to run by a few seconds, and both are dominated by reading and parsing the file.
- **Limitation of the loop:** all data must fit in the driver's memory, and the work runs on one core. MapReduce runs in parallel and only sends small partial results back to the driver.

---

## Q2 – Titles starting with "The" (Person 2)
_To be filled in._

## Q3 – Number of unique terms in titles (Person 3)
_To be filled in._

## Q4 – Each title and how many times it is repeated (Person 2)
_To be filled in._

## Q5 – Combine data of pages (Person 4)
_To be filled in._

---

## Performance comparison (all queries)

| Query | MapReduce time | Loop time |
|---|---|---|
| Q1 | 17.86 s | 14.37 s |
| Q2 | | |
| Q3 | | |
| Q4 | | |
| Q5 | | |
