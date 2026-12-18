package com.example.serviceplatform.Controller;

import org.springframework.web.bind.annotation.RestController;

import com.example.serviceplatform.DTO.CreateService.CreateServiceRequest;
import com.example.serviceplatform.DTO.CreateService.CreateServiceResponse;
import com.example.serviceplatform.Entity.CreateServiceEntity;
import com.example.serviceplatform.Repository.CreateServiceRepository;
import com.example.serviceplatform.Service.CreateServiceService;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;


@RestController
public class PlatformController {
   private final CreateServiceService createServiceService;
   public PlatformController(CreateServiceService createServiceService) {
       this.createServiceService = createServiceService;
   }

   @PostMapping("/createService")
   public CreateServiceResponse createService(@RequestBody CreateServiceRequest request) {   
        return createServiceService.createService(request);
   }
}