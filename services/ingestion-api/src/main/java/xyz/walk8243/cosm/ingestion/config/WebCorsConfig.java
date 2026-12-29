package xyz.walk8243.cosm.ingestion.config;

import java.util.Arrays;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebCorsConfig implements WebMvcConfigurer {

	private final CosmProperties properties;

	public WebCorsConfig(CosmProperties properties) {
		this.properties = properties;
	}

	@Override
	public void addCorsMappings(CorsRegistry registry) {
		String rawOrigins = properties.cors() != null && properties.cors().allowedOrigins() != null
				? properties.cors().allowedOrigins()
				: "";
		String[] origins = Arrays.stream(rawOrigins.split(","))
				.map(String::trim)
				.filter(s -> !s.isEmpty())
				.toArray(String[]::new);

		registry.addMapping("/api/**")
				.allowedOrigins(origins)
				.allowedMethods("GET", "POST", "HEAD", "OPTIONS")
				.allowedHeaders("*")
				.exposedHeaders("Location")
				.maxAge(3600);
	}

}
