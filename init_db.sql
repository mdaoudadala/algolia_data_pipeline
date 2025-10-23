-- Initialize the Algolia warehouse database schema
-- Database: algolia_wh (as per gist configuration)
-- Schema based on actual S3 CSV structure (22 columns)

CREATE TABLE IF NOT EXISTS shopify_configurations (
    -- Primary key (auto-generated)
    db_id SERIAL PRIMARY KEY,
    
    -- Original columns from CSV (in order)
    id VARCHAR(255),
    shop_domain VARCHAR(255),
    application_id VARCHAR(255) NOT NULL,
    autocomplete_enabled BOOLEAN,
    user_created_at_least_one_qr BOOLEAN,
    nbr_merchandised_queries INTEGER,
    nbrs_pinned_items VARCHAR(100),
    showing_logo BOOLEAN,
    has_changed_sort_orders BOOLEAN,
    analytics_enabled BOOLEAN,
    use_metafields BOOLEAN,
    nbr_metafields NUMERIC,
    use_default_colors BOOLEAN,
    show_products BOOLEAN,
    instant_search_enabled BOOLEAN,
    instant_search_enabled_on_collection BOOLEAN,
    only_using_faceting_on_collection BOOLEAN,
    use_merchandising_for_collection BOOLEAN,
    index_prefix VARCHAR(255),
    indexing_paused BOOLEAN,
    install_channel VARCHAR(100),
    export_date VARCHAR(50),
    
    -- Computed column (from assignment requirement)
    has_specific_prefix BOOLEAN NOT NULL,
    
    -- Audit column
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Unique constraint (using id from CSV instead of created_at)
    CONSTRAINT unique_shop_config UNIQUE (shop_domain, application_id, id)
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_application_id ON shopify_configurations(application_id);
CREATE INDEX IF NOT EXISTS idx_shop_domain ON shopify_configurations(shop_domain);
CREATE INDEX IF NOT EXISTS idx_id ON shopify_configurations(id);
CREATE INDEX IF NOT EXISTS idx_export_date ON shopify_configurations(export_date);
CREATE INDEX IF NOT EXISTS idx_has_specific_prefix ON shopify_configurations(has_specific_prefix);
CREATE INDEX IF NOT EXISTS idx_ingestion_time ON shopify_configurations(ingestion_time);

-- Create composite indexes for common queries
CREATE INDEX IF NOT EXISTS idx_app_prefix ON shopify_configurations(application_id, has_specific_prefix);
CREATE INDEX IF NOT EXISTS idx_shop_instant_search ON shopify_configurations(shop_domain, instant_search_enabled);

-- Grant necessary permissions (aligned with gist: algolia_user)
GRANT ALL PRIVILEGES ON TABLE shopify_configurations TO algolia_user;
GRANT USAGE, SELECT ON SEQUENCE shopify_configurations_db_id_seq TO algolia_user;

