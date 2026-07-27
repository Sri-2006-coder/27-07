# 27-07
Task 4:

Develop a MapReduce program to analyze Uber dataset to find the days on which each basement has more trips using the following dataset. The Uber dataset consists of four columns

Dispatching_base_number Date Active_vehicles Trips


A sample Uber dataset similar is created as asked in the question and MapReduce program is implemented on the sample dataset to analyse it. The program will find the days on which each dispatching base has the most trips.

Sample Dataset:

| Dispatching_base_number | Date | Active_vehicles | Trips |

|-------------------------------------|------------ |---------------------|-------|

| B02512 |2024-08-01 | 125 | 5600 |

| B02512 |2024-08-02 | 130 | 5900 |

| B02512 |2024-08-03 | 135 | 6000 |

| B02513 |2024-08-01 | 150 | 7000 |

| B02513 |2024-08-02 | 155 | 7500 |

| B02513 |2024-08-03 | 160 | 7200 |

| B02514 |2024-08-01 | 120 | 5300 |

| B02514 |2024-08-02 | 110 | 4800 |

| B02514 |2024-08-03 | 115 | 5100 |



MapReduce Program

The goal is to find the day with the maximum number of trips for each dispatching base number.


Mapper Class

The Mapper reads the data line by line, splits it into fields, and outputs the dispatching base number as the key and a tuple of date and trips as the value.


Reducer Class

The Reducer receives the dispatching base number as the key and a list of tuples containing dates and trips. It then finds the date with the maximum number of trips for each dispatching base.


Driver Class

The Driver sets up and runs the MapReduce job.

UberMapper.java

```java

import org.apache.hadoop.io.IntWritable;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;


public class UberMapper extends Mapper<Object, Text, Text, Text> {

private Text baseNumber = new Text();

private Text dateTrips = new Text();

@Override

protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {

String line = value.toString();

// SKIP THE HEADER ROW

if (line.contains("Dispatching_base_number") || line.contains("Trips"))

{

return;

}

// Split the line into columns

String[] fields = value.toString().split(",");

if (fields.length == 4) {

// Extract base number, date, and trips

String base = fields[0];

String date = fields[1];

String trips = fields[3];


// Set base number and date-trips pair

baseNumber.set(base);

dateTrips.set(date + "," + trips);


// Emit (base number, date-trips)

context.write(baseNumber, dateTrips);

}

}

}

```

UberReducer.java

```java

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;


public class UberReducer extends Reducer<Text, Text, Text, Text> {

private Text result = new Text();

@Override

protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {

String maxDate = "";

int maxTrips = 0;


// Iterate through values to find the date with the maximum trips

for (Text val : values) {

String[] dateTrips = val.toString().split(",");

String date = dateTrips[0];

int trips = Integer.parseInt(dateTrips[1]);


if (trips > maxTrips) {

maxTrips = trips;

maxDate = date;

}

}


// Emit (base number, maxDate-maxTrips)

result.set(maxDate + "," + maxTrips);

context.write(key, result);

}

}

```

UberDriver.java

```java

import org.apache.hadoop.conf.Configuration;

import org.apache.hadoop.fs.Path;

import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;

import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class UberDriver {

public static void main(String[] args) throws Exception {

if (args.length != 2) {

System.err.println("Usage: UberDriver <input path> <output path>");

System.exit(-1);

}

// Create a new Job

Configuration conf = new Configuration();

Job job = Job.getInstance(conf, "Uber Max Trips");

job.setJarByClass(UberDriver.class);


// Set Mapper and Reducer classes

job.setMapperClass(UberMapper.class);

job.setReducerClass(UberReducer.class);


// Set output key and value classes

job.setOutputKeyClass(Text.class);

job.setOutputValueClass(Text.class);


// Set input and output paths

FileInputFormat.addInputPath(job, new Path(args[0]));

FileOutputFormat.setOutputPath(job, new Path(args[1]));


// Exit based on job result

System.exit(job.waitForCompletion(true) ? 0 : 1);

}

}

```

Steps to Run the MapReduce Program

1. Prepare the Dataset: Save the sample dataset as a CSV file and upload it to HDFS.

Dispatching_base_number,Date,Active_vehicles,Trips

B02512,2024-08-01,125,5600

B02512,2024-08-02,130,5900

B02512,2024-08-03,135,6000

B02513,2024-08-01,150,7000

B02513,2024-08-02,155,7500

B02513,2024-08-03,160,7200

B02514,2024-08-01,120,5300

B02514,2024-08-02,110,4800

B02514,2024-08-03,115,5100

2. Compile the Code: Compile the Java files using Hadoop's libraries.

Mkdir uberclasses

Save the UberMapper.java, UberReducer.java,UberDriver.java files in this directory

Compile all the java files


javac -classpath `hadoop classpath` -d . UberMapper.java UberReducer.java UberDriver.java

```

3. Create a JAR File: Package the compiled classes into a JAR file.

jar -cvf ~/uberclasses/UberJob.jar *.class


4. Run the MapReduce Job: Use the Hadoop command to run the MapReduce job on your input data.


hadoop jar uberclasses/UberJob.jar UberDriver /path to input /path to output


5. Check the Output: Once the job completes, verify the results in the output directory.

```bash

hdfs dfs -ls /path/to/output

hdfs dfs -cat /path/to/output/part-r-00000



Dispatching_base_number,Date,Active_vehicles,Trips
B02512,2024-08-01,125,5600
B02512,2024-08-02,130,5900
B02512,2024-08-03,135,6000
B02513,2024-08-01,150,7000
B02513,2024-08-02,155,7500
B02513,2024-08-03,160,7200
B02514,2024-08-01,120,5300
B02514,2024-08-02,110,4800
B02514,2024-08-03,115,5100
