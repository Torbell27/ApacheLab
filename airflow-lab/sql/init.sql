-- Справочник стран
CREATE TABLE IF NOT EXISTS country_dim (
    country        VARCHAR(100) PRIMARY KEY,
    region         VARCHAR(100),
    currency_code  VARCHAR(10),
    population     BIGINT,
    market_size    VARCHAR(20),
    enriched_at    TIMESTAMP DEFAULT NOW()
);

-- Факты продаж (локальная валюта, загружается из CSV)
CREATE TABLE IF NOT EXISTS sales_fact (
    transaction_id   UUID PRIMARY KEY,
    user_name        VARCHAR(100),
    age              INT,
    country          VARCHAR(100),
    product_category VARCHAR(100),
    amount_local     NUMERIC(10, 2),
    currency         VARCHAR(10),
    age_group        VARCHAR(20),
    tx_date          DATE,
    load_date        TIMESTAMP DEFAULT NOW()
);

-- Курсы валют (обновляется Airflow)
CREATE TABLE IF NOT EXISTS exchange_rates (
    currency_code VARCHAR(10),
    rate_to_usd   NUMERIC(10, 6),
    updated_at    TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (currency_code, updated_at)
);

-- Погода в странах (обновляется Airflow)
CREATE TABLE IF NOT EXISTS weather_data (
    country       VARCHAR(100),
    temperature   NUMERIC(5, 2),
    weather_code  INT,
    updated_at    TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (country, updated_at)
);

-- Итоговые продажи в USD
CREATE TABLE IF NOT EXISTS sales_fact_usd (
    transaction_id UUID,
    country        VARCHAR(100),
    amount_usd     NUMERIC(10, 2),
    age_group      VARCHAR(20),
    tx_date        DATE,
    updated_at     TIMESTAMP DEFAULT NOW()
);

-- Обогащённые продажи (с погодой)
CREATE TABLE IF NOT EXISTS sales_fact_weather (
    transaction_id UUID,
    country        VARCHAR(100),
    amount_usd     NUMERIC(10, 2),
    age_group      VARCHAR(20),
    temperature    NUMERIC(5, 2),
    weather_code   INT,
    tx_date        DATE,
    updated_at     TIMESTAMP DEFAULT NOW()
);

-- Справочник стран с координатами столиц (для API погоды)
CREATE TABLE IF NOT EXISTS country_capitals (
    country   VARCHAR(100) PRIMARY KEY,
    latitude  NUMERIC(9, 6),
    longitude NUMERIC(9, 6)
);

-- Начальные данные: страны и координаты столиц
INSERT INTO country_dim (country, region, currency_code, population, market_size) VALUES
('Germany', 'Europe', 'EUR', 83000000, 'Medium'),
('United States', 'Americas', 'USD', 331000000, 'Large'),
('Japan', 'Asia', 'JPY', 125000000, 'Large'),
('France', 'Europe', 'EUR', 67000000, 'Medium'),
('United Kingdom', 'Europe', 'GBP', 67000000, 'Medium'),
('Canada', 'Americas', 'CAD', 38000000, 'Small'),
('Australia', 'Oceania', 'AUD', 26000000, 'Small'),
('Brazil', 'Americas', 'BRL', 215000000, 'Large'),
('India', 'Asia', 'INR', 1400000000, 'Large'),
('China', 'Asia', 'CNY', 1400000000, 'Large')
ON CONFLICT (country) DO NOTHING;

INSERT INTO country_capitals (country, latitude, longitude) VALUES
('Germany', 52.5200, 13.4050),
('United States', 38.9072, -77.0369),
('Japan', 35.6762, 139.6503),
('France', 48.8566, 2.3522),
('United Kingdom', 51.5074, -0.1278),
('Canada', 45.4215, -75.6972),
('Australia', -35.2809, 149.1300),
('Brazil', -15.8267, -47.9218),
('India', 28.6139, 77.2090),
('China', 39.9042, 116.4074)
ON CONFLICT (country) DO NOTHING;