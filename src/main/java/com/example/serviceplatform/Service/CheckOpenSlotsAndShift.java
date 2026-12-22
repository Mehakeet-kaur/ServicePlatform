package com.example.serviceplatform.Service;

import com.example.serviceplatform.Repository.SlotsClosedRepository;
import com.example.serviceplatform.Repository.SlotsOpenRepository;

import java.time.LocalDate;
import java.util.List;

import com.example.serviceplatform.Entity.ServiceEntity;
import org.springframework.stereotype.Service;

@Service
public class CheckOpenSlotsAndShift {
    private final SlotsOpenRepository slotsOpenRepository;
    private final SlotsClosedRepository slotsClosedRepository;

    public CheckOpenSlotsAndShift(SlotsOpenRepository slotsOpenRepository, SlotsClosedRepository slotsClosedRepository) {
        this.slotsOpenRepository = slotsOpenRepository;
        this.slotsClosedRepository = slotsClosedRepository;
    }

    public void checkOpenSlotsAndShift() {
        // Implement the logic to check open slots and shift them if necessary
        // You can use slotsOpenRepository and slotsClosedRepository to interact with the database
        List<ServiceEntity> OpenSlots = slotsClosedRepository.findBySlotOpenLessThanEqualOrderBySlotOpenAscIdAsc(LocalDate.now());
        for (ServiceEntity OpenSlot : OpenSlots) {
            slotsOpenRepository.save(OpenSlot);
            slotsClosedRepository.delete(OpenSlot);
        }
    }
}
