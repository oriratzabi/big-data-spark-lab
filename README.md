# Big Data – Spark Training

## Exercise 1: Change Second Stage to 5 Tasks

### Q1. Updated Code (`spark-word-count.py`)
```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])
    counts = text_file.flatMap(lambda line: line.split(" ")) \
             .repartition(5) \
             .map(lambda word: (word, 1)) \
             .reduceByKey(lambda a, b: a + b) \
             .filter(lambda x: len(x[0])>5)
    # "takeOrdered" is an action. 
    list = counts.takeOrdered(40, key = lambda x: -x[1])
    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")
```

### Q2. Spark History Screenshot (5/5 Tasks)
<img width="2877" height="987" alt="image" src="https://github.com/user-attachments/assets/855c594a-291e-4bf2-8507-69b374e1b07b" />


## Exercise 1: Change Second Stage to 5 Tasks
### Q1. Updated Code (`spark-word-count.py`)
```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])
    
    # Cache after reduceByKey so both actions reuse the distinct word counts from memory
    word_counts = text_file.flatMap(lambda line: line.split(" ")) \
                  .repartition(5) \
                  .map(lambda word: (word, 1)) \
                  .reduceByKey(lambda a, b: a + b) \
                  .cache()

    counts = word_counts.filter(lambda x: len(x[0]) > 5)

    # "takeOrdered" is an action.
    top_words = counts.takeOrdered(40, key=lambda x: -x[1])
    print("--------------------------------------------")
    print(*top_words, sep="\n")
    print("--------------------------------------------")
    print("Total distinct words:", word_counts.count())
    print("--------------------------------------------")
```

### Q2. output of the number of words found
<img width="1947" height="785" alt="image" src="https://github.com/user-attachments/assets/d3615c41-2ee1-4240-9eaa-d3631d91ddde" />
