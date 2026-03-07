package com.carrera.dcache;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class DcacheApplication {

	public static void main(String[] args) {
		SpringApplication.run(DcacheApplication.class, args);
	}

}
