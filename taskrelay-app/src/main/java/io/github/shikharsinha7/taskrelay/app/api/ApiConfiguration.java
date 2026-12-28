package io.github.shikharsinha7.taskrelay.app.api;

import com.zaxxer.hikari.HikariDataSource;
import io.github.shikharsinha7.taskrelay.JobClient;
import io.github.shikharsinha7.taskrelay.JobReader;
import io.github.shikharsinha7.taskrelay.QueueAdmin;
import io.github.shikharsinha7.taskrelay.metrics.QueueEvents;
import io.github.shikharsinha7.taskrelay.schedule.CronParser;
import io.github.shikharsinha7.taskrelay.schedule.ScheduleAdmin;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
class ApiConfiguration implements WebMvcConfigurer {

    @Bean
    JobClient jobClient(HikariDataSource pool) {
        return new JobClient(pool);
    }

    @Bean
    JobReader jobReader(HikariDataSource pool) {
        return new JobReader(pool);
    }

    @Bean
    QueueAdmin queueAdmin(HikariDataSource pool) {
        return new QueueAdmin(pool);
    }

    @Bean
    ScheduleAdmin scheduleAdmin(HikariDataSource pool, CronParser cron, QueueEvents events) {
        return new ScheduleAdmin(pool, cron, events);
    }

    /** Everything under /v1. The health check needs no token. */
    @Bean
    FilterRegistrationBean<TokenFilter> tokenFilter(@Value("${taskrelay.api.token:}") String token, JsonMapper json) {
        FilterRegistrationBean<TokenFilter> filter = new FilterRegistrationBean<>(new TokenFilter(token, json));
        filter.addUrlPatterns("/v1/*");
        return filter;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new NothingIsIgnored()).addPathPatterns("/v1/**");
    }
}
