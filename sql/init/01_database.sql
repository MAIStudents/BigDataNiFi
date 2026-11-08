CREATE DATABASE metabase;
CREATE ROLE report_reader LOGIN PASSWORD 'reports';
CREATE TABLE public.sales (
id integer,
customer_first_name text,
customer_last_name text,
customer_age integer,
customer_email text,
customer_country text,
customer_postal_code text,
customer_pet_type text,
customer_pet_name text,
customer_pet_breed text,
seller_first_name text,
seller_last_name text,
seller_email text,
seller_country text,
seller_postal_code text,
product_name text,
product_category text,
product_price numeric(10,2),
product_quantity integer,
sale_date date,
sale_customer_id integer,
sale_seller_id integer,
sale_product_id integer,
sale_quantity integer,
sale_total_price numeric(12,2),
store_name text,
store_location text,
store_city text,
store_state text,
store_country text,
store_phone text,
store_email text,
pet_category text,
product_weight numeric(8,2),
product_color text,
product_size text,
product_brand text,
product_material text,
product_description text,
product_rating numeric(2,1),
product_reviews integer,
product_release_date date,
product_expiry_date date,
supplier_name text,
supplier_contact text,
supplier_email text,
supplier_phone text,
supplier_address text,
supplier_city text,
supplier_country text,
source_id bigint,
source_file text,
PRIMARY KEY(source_id));
CREATE TABLE public.ingest_progress (singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),processed bigint NOT NULL DEFAULT 0);
INSERT INTO public.ingest_progress VALUES (true,0);
CREATE FUNCTION public.count_ingest() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE public.ingest_progress SET processed=processed+1 WHERE singleton;
 RETURN NEW;
END $$;
CREATE TRIGGER count_ingest AFTER INSERT OR UPDATE ON public.sales FOR EACH ROW EXECUTE FUNCTION public.count_ingest();
