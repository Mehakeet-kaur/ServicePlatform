package com.example.serviceplatform.Schedular;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import com.example.serviceplatform.Service.CheckOpenSlotsAndShift;

@Component
public class OpenSlotsShifting {
    private final CheckOpenSlotsAndShift checkOpenSlotsAndShift;

    public OpenSlotsShifting(CheckOpenSlotsAndShift checkOpenSlotsAndShift) {
        this.checkOpenSlotsAndShift = checkOpenSlotsAndShift;
    }
    @Scheduled(cron = "0 0 * * * *") // Runs every hour
    public void checkAndMoveSlots() {
        checkOpenSlotsAndShift.checkOpenSlotsAndShift();
    }
}
