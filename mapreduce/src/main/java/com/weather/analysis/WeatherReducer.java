package com.weather.analysis;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

public class WeatherReducer extends Reducer<Text, Text, Text, Text> {
    
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) 
            throws IOException, InterruptedException {
        
        double totalTemp = 0.0;
        double totalPrecip = 0.0;
        int count = 0;
        
        // Sum up all temperatures and precipitation
        for (Text value : values) {
            try {
                String[] parts = value.toString().split(",");
                
                if (parts.length >= 3) {
                    double temp = Double.parseDouble(parts[0]);
                    double precip = Double.parseDouble(parts[1]);
                    int recordCount = Integer.parseInt(parts[2]);
                    
                    totalTemp += temp;
                    totalPrecip += precip;
                    count += recordCount;
                }
            } catch (Exception e) {
                // Skip malformed values
                continue;
            }
        }
        
        // Calculate mean temperature
        if (count > 0) {
            double meanTemp = totalTemp / count;
            
            // Parse key to get readable output
            String[] keyParts = key.toString().split("-");
            String cityName = keyParts[0];
            String year = keyParts[1];
            String month = keyParts[2];
            
            // Format output with proper message
            String output = String.format(
                "%s had a total precipitation of %.2f hours with a mean temperature of %.2f for month %s in year %s",
                cityName, totalPrecip, meanTemp, month, year
            );
            
            context.write(new Text(output), new Text(""));
        }
    }
}