package art.limitium.kafe.kscore;

import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * kscore's jar carries an {@code application.yaml}, which an application without its own loads. kscore's tests never
 * load it, as their own {@code application.yaml} comes first: read it here.
 */
class ShippedApplicationYamlTest {

    @Test
    void readsAsSpringBootConfig() throws IOException {
        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                .load("kscore", new FileSystemResource("src/main/resources/application.yaml"));

        assertEquals(1, sources.size());
        PropertySource<?> config = sources.get(0);
        assertEquals("NONE", config.getProperty("spring.main.web-application-type"));
        assertEquals("localhost:9092", config.getProperty("spring.kafka.bootstrap-servers"));
        assertEquals(512, config.getProperty("spring.kafka.consumer.max-poll-records"));
        assertEquals(9001, config.getProperty("management.server.port"));
        assertEquals("debug", config.getProperty("logging.level.root"));
        assertEquals("debug", config.getProperty("logging.level.art.limitium.kafe.kscore"));
    }
}
