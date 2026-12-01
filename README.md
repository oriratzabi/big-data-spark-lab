# Big Data – Spark Training

## Exercise 1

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
    
    list = counts.takeOrdered(40, key = lambda x: -x[1])
    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")
```

### Q2. Spark History Screenshot (5/5 Tasks)
<img width="2877" height="987" alt="image" src="https://github.com/user-attachments/assets/855c594a-291e-4bf2-8507-69b374e1b07b" />


## Exercise 2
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

    top_words = counts.takeOrdered(40, key=lambda x: -x[1])
    print("--------------------------------------------")
    print(*top_words, sep="\n")
    print("--------------------------------------------")
    print("Total distinct words:", word_counts.count())
    print("--------------------------------------------")
```

### Q2. Output of the number of words found
<img width="1947" height="785" alt="image" src="https://github.com/user-attachments/assets/d3615c41-2ee1-4240-9eaa-d3631d91ddde" />


## Exercise 3
### Q1. DAG screenshot
<img width="2849" height="1277" alt="image" src="https://github.com/user-attachments/assets/d6420c4a-ec45-42e6-9440-1ee978ed3ede" />


## Exercise 4
### Q1. Updated Code (`spark-word-count.py`)
```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])

    longest_word = text_file.flatMap(lambda line: line.split()) \
                   .map(lambda word: word.rstrip(".,")) \
                   .filter(lambda word: word.isalpha()) \
                   .reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("--------------------------------------------")
    print("Longest word:", longest_word)
    print("Length:", len(longest_word))
    print("--------------------------------------------")
```

### Q2. Output screenshot
<img width="1933" height="817" alt="image" src="https://github.com/user-attachments/assets/d6267551-b36f-4bc8-9931-b34c8ce5fb08" />



## Exercise 5
### Q1. Updated Code (`count_words_in_line.py`)
```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])

    max_line = text_file.map(lambda line: (len(line.split()), line)) \
               .reduce(lambda a, b: a if a[0] >= b[0] else b)

    print("--------------------------------------------")
    print("Max words in a line:", max_line[0])
    print("Line:", max_line[1])
    print("--------------------------------------------")
```

### Q2. Output screenshot
<img width="1956" height="1127" alt="image" src="https://github.com/user-attachments/assets/53ab075c-7a30-4fdc-9db4-66251dbd6403" />
