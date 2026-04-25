package com.flashsale.inventory;

import com.flashsale.inventory.model.ProductInventory;
import com.flashsale.inventory.repo.ProductInventoryRepository;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class InventoryApplication {
    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }

    @Bean
    CommandLineRunner seed(ProductInventoryRepository repository) {
        return args -> repository.saveIfMissing("flash-product-1", 5_000);
    }
}
