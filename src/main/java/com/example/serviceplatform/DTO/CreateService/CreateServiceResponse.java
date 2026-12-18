package com.example.serviceplatform.DTO.CreateService;

import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor 
@AllArgsConstructor 
public class CreateServiceResponse {
    public UUID id;
    public String name;
}
