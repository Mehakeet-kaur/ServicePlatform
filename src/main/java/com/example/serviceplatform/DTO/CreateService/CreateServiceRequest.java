package com.example.serviceplatform.DTO.CreateService;

import java.time.LocalDate;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data 
@NoArgsConstructor 
@AllArgsConstructor 
public class CreateServiceRequest {
    public String name;
    public LocalDate startDate;
    public LocalDate endDate;
    public String interval;
    public Integer limitOfEachSlot;
    public Integer slotOpen;
    public Integer serviceVisible;
}
