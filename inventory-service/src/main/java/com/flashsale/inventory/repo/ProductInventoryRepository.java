package com.flashsale.inventory.repo;

import com.flashsale.inventory.model.ProductInventory;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface ProductInventoryRepository extends JpaRepository<ProductInventory, String> {
    @Modifying
    @Transactional
    @Query("update ProductInventory p set p.available = p.available - :quantity where p.productId = :productId and p.available >= :quantity")
    int reserve(@Param("productId") String productId, @Param("quantity") int quantity);

    default void saveIfMissing(String productId, int available) {
        if (!existsById(productId)) {
            save(new ProductInventory(productId, available));
        }
    }
}
