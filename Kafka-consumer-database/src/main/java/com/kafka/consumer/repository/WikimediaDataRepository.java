package com.kafka.consumer.repository;

import com.kafka.consumer.entity.WikiMediaData;
import org.springframework.data.jpa.repository.JpaRepository;

public interface WikimediaDataRepository extends JpaRepository<WikiMediaData,Long> {
}
