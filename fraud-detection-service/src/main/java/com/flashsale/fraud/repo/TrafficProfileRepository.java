package com.flashsale.fraud.repo;

import com.flashsale.fraud.model.TrafficProfile;
import org.springframework.data.jpa.repository.JpaRepository;

public interface TrafficProfileRepository extends JpaRepository<TrafficProfile, String> {
}
