package com.example.serviceplatform.Repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.example.serviceplatform.Entity.CreateServiceEntity;

public interface CreateServiceRepository extends JpaRepository<CreateServiceEntity, UUID> {
}
