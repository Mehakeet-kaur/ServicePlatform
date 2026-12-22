package com.example.serviceplatform.Entity;


import java.time.LocalDate;
import java.util.UUID;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;


@Entity
@Data
@NoArgsConstructor 
@AllArgsConstructor 
@Table(name = "services")
public class CreateServiceEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    public UUID id;
    public String name;
    public LocalDate startDate;
    public LocalDate endDate;
    public String interval;
    public Integer limitOfEachSlot;
    public Integer slotOpen;
    public Integer serviceVisible;

}
