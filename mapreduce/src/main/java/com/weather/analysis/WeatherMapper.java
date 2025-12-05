package com.weather.analysis;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.fs.Path;
import java.io.IOException;
import java.io.BufferedReader;
import java.io.FileReader;
import java.util.HashMap;
import java.net.URI;

public class WeatherMapper extends Mapper<LongWritable, Text, Text, Text> {
    
    private HashMap<String, String> locationMap = new HashMap<>();
    
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // Load location data from distributed cache
        URI[] cacheFiles = context.getCacheFiles();
        
        if (cacheFiles != null && cacheFiles.length > 0) {
            try {
                String localPath = "./locationData.csv";
                BufferedReader reader = new BufferedReader(new FileReader(localPath));
                String line;
                
                // Skip header
                reader.readLine();
                
                // Read location data
                while ((line = reader.readLine()) != null) {
                    String[] fields = line.split(",");
                    if (fields.length >= 7) {
                        String locationId = fields[0].trim();
                        String cityName = fields[6].trim();
                        locationMap.put(locationId, cityName);
                    }
                }
                reader.close();
            } catch (Exception e) {
                System.err.println("Error loading location data: " + e.getMessage());
            }
        }
    }
    
    @Override
    public void map(LongWritable key, Text value, Context context) 
            throws IOException, InterruptedException {
        
        String line = value.toString();
        
        // Skip header line
        if (line.startsWith("location_id") || line.trim().isEmpty()) {
            return;
        }
        
        try {
            String[] fields = line.split(",");
            
            // Ensure we have enough fields
            if (fields.length < 11) {
                return;
            }
            
            // Parse fields from weatherData.csv
            String locationId = fields[0].trim();
            String date = fields[1].trim();
            String tempMean = fields[4].trim();  // temperature_2m_mean
            String precipSum = fields[11].trim();  // precipitation_sum
            
            // Skip records with missing or invalid data
            if (tempMean.isEmpty() || precipSum.isEmpty() || 
                tempMean.equals("########") || precipSum.equals("########") ||
                date.isEmpty()) {
                return;
            }
            
            // Parse numeric values to validate
            double temp = Double.parseDouble(tempMean);
            double precip = Double.parseDouble(precipSum);
            
            // Skip invalid temperatures (sanity check for Sri Lanka)
            if (temp < 10 || temp > 50) {
                return;
            }
            
            // Parse date to extract year and month
            String[] dateParts = date.split("/");
            if (dateParts.length != 3) {
                return;
            }
            
            String month = dateParts[0];
            String year = dateParts[2];
            
            // Ensure month is 2 digits (01, 02, etc.)
            if (month.length() == 1) {
                month = "0" + month;
            }
            
            // Get city name from location map
            String cityName = locationMap.getOrDefault(locationId, "Unknown_" + locationId);
            
            // Create composite key: cityName-year-month
            String compositeKey = cityName + "-" + year + "-" + month;
            
            // Create composite value: temperature,precipitation,count
            String compositeValue = tempMean + "," + precipSum + ",1";
            
            // Emit
            context.write(new Text(compositeKey), new Text(compositeValue));
            
        } catch (NumberFormatException e) {
            // Skip records with invalid numeric values
            return;
        } catch (Exception e) {
            // Skip any other malformed records
            return;
        }
    }
}