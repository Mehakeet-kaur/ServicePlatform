package com.example.serviceplatform.DTO.CreateService;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data 
@NoArgsConstructor 
@AllArgsConstructor 
public class CreateServiceRequest {
    public String name;
    public String startTime;
    public String endTime;
    public String interval;
    public Integer limitOfEachSlot;
    public Integer slotOpen;
    public Integer serviceVisible;
}
