package com.weather.analysis;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class WeatherAnalysisDriver extends Configured implements Tool {
    
    @Override
    public int run(String[] args) throws Exception {
        
        if (args.length != 3) {
            System.err.println("Usage: WeatherAnalysisDriver <weather_input> <location_file> <output>");
            System.err.println("  weather_input: HDFS path to weatherData.csv");
            System.err.println("  location_file: HDFS path to locationData.csv");
            System.err.println("  output: HDFS path for output");
            return -1;
        }
        
        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "Weather Monthly Aggregation");
        
        job.setJarByClass(WeatherAnalysisDriver.class);
        job.setMapperClass(WeatherMapper.class);
        job.setReducerClass(WeatherReducer.class);
        
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        
        // Add location data to distributed cache
        job.addCacheFile(new Path(args[1]).toUri());
        
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));
        
        // Set number of reduce tasks
        job.setNumReduceTasks(4);
        
        return job.waitForCompletion(true) ? 0 : 1;
    }
    
    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new Configuration(), new WeatherAnalysisDriver(), args);
        System.exit(exitCode);
    }
}