-- LANDING ZONE (screenshots: customer_landing, accelerometer_landing, step_trainer_landing)
SELECT * FROM stedi.customer_landing LIMIT 20;
SELECT COUNT(*) FROM stedi.customer_landing;                                        -- 956
SELECT * FROM stedi.customer_landing WHERE sharewithresearchasofdate IS NULL LIMIT 20;  -- blank consent dates exist
SELECT * FROM stedi.accelerometer_landing LIMIT 20;
SELECT COUNT(*) FROM stedi.accelerometer_landing;                                   -- 81273
SELECT * FROM stedi.step_trainer_landing LIMIT 20;
SELECT COUNT(*) FROM stedi.step_trainer_landing;                                    -- 28680

-- TRUSTED ZONE
SELECT * FROM stedi.customer_trusted LIMIT 20;
SELECT COUNT(*) FROM stedi.customer_trusted;                                        -- 482
SELECT COUNT(*) FROM stedi.customer_trusted WHERE sharewithresearchasofdate IS NULL; -- 0
SELECT COUNT(*) FROM stedi.accelerometer_trusted;                                   -- 40981
SELECT COUNT(*) FROM stedi.step_trainer_trusted;                                    -- 14460

-- CURATED ZONE
SELECT COUNT(*) FROM stedi.customer_curated;                                        -- 482
SELECT COUNT(*) FROM stedi.machine_learning_curated;                                -- 43681
