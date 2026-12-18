package com.example.serviceplatform.Schedular;

import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;
import com.example.serviceplatform.Service.ServiceEventVisibilityService;

@Component
public class ServiceEventVisibilityScheduler {

    private final ServiceEventVisibilityService serviceEventVisibilityService;

    public ServiceEventVisibilityScheduler(ServiceEventVisibilityService serviceEventVisibilityService) {
        this.serviceEventVisibilityService = serviceEventVisibilityService;
    }

    @Scheduled(cron = "0 0 * * * *") // Runs every hour
    public void checkAndPublishNonVisibleEvents() {
        serviceEventVisibilityService.checkAndPublishNonVisibleEvents();
    }
}

