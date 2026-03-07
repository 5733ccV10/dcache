package com.carrera.dcache;

import org.springframework.boot.SpringApplication;

public class TestDcacheApplication {

	public static void main(String[] args) {
		SpringApplication.from(DcacheApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
