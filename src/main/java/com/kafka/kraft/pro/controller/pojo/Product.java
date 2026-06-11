package com.kafka.kraft.pro.controller.pojo;


import com.kafka.kraft.pro.controller.constant.ProductStatus;

public record Product(Integer productId, String brand, String productName, ProductStatus productStatus) {
}
