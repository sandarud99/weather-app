package com.weather.analysis;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class MaxPrecipitationMapper extends Mapper<LongWritable, Text, Text, Text> {
    
    @Override
    public void map(LongWritable key, Text value, Context context) 
            throws IOException, InterruptedException {
        
        String line = value.toString();
        
        // Skip header
        if (line.startsWith("location_id") || line.trim().isEmpty()) {
            return;
        }
        
        try {
            String[] fields = line.split(",");
            
            if (fields.length < 12) {
                return;
            }
            
            String date = fields[1].trim();
            String precipSum = fields[11].trim();  // precipitation_sum column
            
            // Skip invalid data
            if (precipSum.isEmpty() || precipSum.equals("########") || date.isEmpty()) {
                return;
            }
            
            // Validate precipitation value
            double precip = Double.parseDouble(precipSum);
            if (precip < 0) {
                return;
            }
            
            // Parse date
            String[] dateParts = date.split("/");
            if (dateParts.length != 3) {
                return;
            }
            
            String month = dateParts[0];
            String year = dateParts[2];
            
            // Ensure month is 2 digits
            if (month.length() == 1) {
                month = "0" + month;
            }
            
            // Create key: year-month
            String yearMonth = year + "-" + month;
            
            // Emit year-month and precipitation
            context.write(new Text(yearMonth), new Text(precipSum));
            
        } catch (NumberFormatException e) {
            return;
        } catch (Exception e) {
            return;
        }
    }
}