#Makeup-Manaswini-Rakasi-12900
#700755885


#MAPPER CODE

package com.example;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class MM_Mapper extends Mapper<LongWritable, Text, Text, Text> {

    private int matrixAColumns;
    private int matrixBRows;

    @Override
    protected void setup(Context context) {
        matrixAColumns = context.getConfiguration().getInt("matrixA.columns", 0);
        matrixBRows = context.getConfiguration().getInt("matrixB.rows", 0);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String[] tokens = value.toString().split(",");

        if (tokens[0].equals("dimensions")) {
            // Skip dimension lines
            return;
        }

        String matrixName = tokens[0];
        int row = Integer.parseInt(tokens[1]);
        int col = Integer.parseInt(tokens[2]);
        int val = Integer.parseInt(tokens[3]);

        if (matrixName.equals("A")) {
            for (int k = 0; k < matrixBRows; k++) {  // Emit keys for every column in B
                context.write(new Text(row + "," + k), new Text("A," + col + "," + val));
            }
        } else if (matrixName.equals("B")) {
            for (int i = 0; i < matrixAColumns; i++) {  // Emit keys for every row in A
                context.write(new Text(i + "," + col), new Text("B," + row + "," + val));
            }
        }
    }
}

#REDUCER CODE

package com.example;


import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;


import java.io.IOException;
import java.util.HashMap;
import java.util.Map;


public class MM_Reducer extends Reducer<Text, Text, Text, IntWritable> {


    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        Map<Integer, Integer> matrixA = new HashMap<>();
        Map<Integer, Integer> matrixB = new HashMap<>();


        for (Text value : values) {
            String[] tokens = value.toString().split(",");
            String matrixName = tokens[0];
            int index = Integer.parseInt(tokens[1]);
            int val = Integer.parseInt(tokens[2]);


            if (matrixName.equals("A")) {
                matrixA.put(index, val);
            } else if (matrixName.equals("B")) {
                matrixB.put(index, val);
            }
        }


        // Compute the dot product
        int sum = 0;
        for (int k : matrixA.keySet()) {
            if (matrixB.containsKey(k)) {
                sum += matrixA.get(k) * matrixB.get(k);
            }
        }

        if (sum != 0)
        {
            context.write(key, new IntWritable(sum));
        }


    }
}

#RUNNER CODE

package com.example;


import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


import java.io.BufferedReader;
import java.io.InputStreamReader;


public class MM_Runner {


    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);


        // Open the input file(s) and extract matrix dimensions
        Path inputPath = new Path(args[0]);
        FSDataInputStream inputStream = fs.open(inputPath);
        BufferedReader br = new BufferedReader(new InputStreamReader(inputStream));


        String line;
        while ((line = br.readLine()) != null) {
            if (line.startsWith("dimensions")) {
                String[] tokens = line.split(",");
                if (tokens[1].equals("A")) {
                    conf.setInt("matrixA.rows", Integer.parseInt(tokens[2]));
                    conf.setInt("matrixA.columns", Integer.parseInt(tokens[3]));
                } else if (tokens[1].equals("B")) {
                    conf.setInt("matrixB.rows", Integer.parseInt(tokens[2]));
                    conf.setInt("matrixB.columns", Integer.parseInt(tokens[3]));
                }
            }
        }
        br.close();


        // Set up the job
        Job job = Job.getInstance(conf, "Generic Matrix Multiplication");
        job.setJarByClass(MM_Runner.class);
        job.setMapperClass(MM_Mapper.class);
        job.setReducerClass(MM_Reducer.class);


        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);


        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));


        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}


