CREATE TABLE IF NOT EXISTS users (
    user_id SERIAL PRIMARY KEY,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    email VARCHAR(255) UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS products (
    product_id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    price DECIMAL(10,2) NOT NULL
);

INSERT INTO users (email) VALUES 
('john@example.com'),
('jane@example.com'),
('bob@example.com'),
('alice@example.com'),
('charlie@example.com'),
('diana@example.com'),
('eve@example.com'),
('frank@example.com'),
('grace@example.com'),
('henry@example.com');

INSERT INTO products (name, price) VALUES 
('Laptop', 999.99),
('Mouse', 29.99),
('Keyboard', 89.99),
('Monitor', 299.99),
('Headphones', 149.99),
('Phone', 699.99),
('Tablet', 399.99),
('Charger', 19.99),
('Case', 39.99),
('Screen Protector', 14.99);
