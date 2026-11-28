package com.example.UrlMonitor;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class UrlMonitorApplicationTests {

	@Autowired
	private ApplicationContext applicationContext;

	@Autowired
	private ProcessRoleProperties processRoleProperties;

	@Test
	void contextLoads() {
		assertThat(processRoleProperties.getActive()).isEqualTo(ProcessRoleProperties.Role.ALL);
		Map<String, NewTopic> topics = applicationContext.getBeansOfType(NewTopic.class);
		assertThat(topics).hasSize(4);
	}
}
