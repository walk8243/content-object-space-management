package xyz.walk8243.cosm.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;
import xyz.walk8243.cosm.ingestion.config.CosmProperties;

@SpringBootApplication
@EnableConfigurationProperties(CosmProperties.class)
@EnableScheduling
public class IngestionApiApplication {

	public static void main(String[] args) {
		SpringApplication.run(IngestionApiApplication.class, args);
	}

}
