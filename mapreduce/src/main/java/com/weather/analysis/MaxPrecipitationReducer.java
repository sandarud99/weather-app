package com.weather.analysis;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class MaxPrecipitationReducer extends Reducer<Text, Text, Text, Text> {
    
    private HashMap<String, Double> monthTotals = new HashMap<>();
    
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) 
            throws IOException, InterruptedException {
        
        double totalPrecip = 0.0;
        
        // Sum precipitation for this year-month
        for (Text value : values) {
            try {
                totalPrecip += Double.parseDouble(value.toString());
            } catch (NumberFormatException e) {
                continue;
            }
        }
        
        // Store in map for later comparison
        monthTotals.put(key.toString(), totalPrecip);
    }
    
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        
        // Find maximum precipitation month
        double maxPrecipitation = Double.MIN_VALUE;
        String maxYearMonth = "";
        
        for (Map.Entry<String, Double> entry : monthTotals.entrySet()) {
            if (entry.getValue() > maxPrecipitation) {
                maxPrecipitation = entry.getValue();
                maxYearMonth = entry.getKey();
            }
        }
        
        if (!maxYearMonth.isEmpty()) {
            // Parse year-month
            String[] parts = maxYearMonth.split("-");
            String year = parts[0];
            String monthNum = parts[1];
            
            // Convert month number to name
            String monthName = getMonthName(monthNum);
            
            // Format output
            String output = String.format(
                "%s in %s had the highest total precipitation of %.2f hours",
                monthName, year, maxPrecipitation
            );
            
            context.write(new Text(output), new Text(""));
        }
    }
    
    private String getMonthName(String month) {
        String[] months = {
            "", "January", "February", "March", "April", "May", "June",
            "July", "August", "September", "October", "November", "December"
        };
        
        try {
            int monthNum = Integer.parseInt(month);
            if (monthNum >= 1 && monthNum <= 12) {
                return months[monthNum];
            }
        } catch (NumberFormatException e) {
            return month;
        }
        
        return month;
    }
}