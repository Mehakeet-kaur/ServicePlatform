package com.example.serviceplatform;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class ServiceplatformApplication {

	public static void main(String[] args) {
		SpringApplication.run(ServiceplatformApplication.class, args);
	}

}
