-- SQL database layer (PostgreSQL).
-- The lab handout uses a "products" table as the canonical example domain.
CREATE TABLE IF NOT EXISTS products (
    id          INT PRIMARY KEY,
    name        VARCHAR(255) NOT NULL,
    price       DECIMAL(10,2),
    updated_at  TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Automatically advance updated_at on UPDATE when the caller omits it so
-- normal SQL UPDATE statements are always detected by the Producer watermark.
CREATE OR REPLACE FUNCTION products_bump_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN
        NEW.updated_at := clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_products_bump_updated_at ON products;
CREATE TRIGGER trg_products_bump_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW
    EXECUTE FUNCTION products_bump_updated_at();

-- Tombstone log so SQL DELETE statements also propagate through Kafka -> MongoDB.
CREATE TABLE IF NOT EXISTS product_deletes (
    seq         BIGSERIAL PRIMARY KEY,
    id          INT NOT NULL,
    deleted_at  TIMESTAMP WITH TIME ZONE DEFAULT clock_timestamp()
);

CREATE OR REPLACE FUNCTION products_log_delete()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO product_deletes (id, deleted_at)
    VALUES (OLD.id, clock_timestamp());
    RETURN OLD;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_products_log_delete ON products;
CREATE TRIGGER trg_products_log_delete
    AFTER DELETE ON products
    FOR EACH ROW
    EXECUTE FUNCTION products_log_delete();

-- Seed a couple of rows (idempotent so re-running is safe).
INSERT INTO products (id, name, price, updated_at) VALUES
    (1, 'Keyboard', 1200.00, CURRENT_TIMESTAMP),
    (2, 'Monitor',  3500.00, CURRENT_TIMESTAMP)
ON CONFLICT (id) DO NOTHING;
