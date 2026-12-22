package com.example.serviceplatform.Repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.example.serviceplatform.Entity.ServiceEntity;

public interface SlotsOpenRepository extends JpaRepository<ServiceEntity, UUID> {
    
}
