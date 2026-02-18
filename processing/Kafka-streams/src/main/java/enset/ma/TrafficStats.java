package enset.ma;

import com.fasterxml.jackson.databind.JsonNode;

public class TrafficStats {
    public double avgSpeed = 0;
    public double avgOccupancy = 0;
    public int count = 0;

    public TrafficStats update(JsonNode json) {
        this.count++;
        this.avgSpeed = (this.avgSpeed * (count - 1) + json.get("average_speed").asDouble()) / count;
        this.avgOccupancy = (this.avgOccupancy * (count - 1) + json.get("occupancy_rate").asDouble()) / count;
        return this;
    }
}