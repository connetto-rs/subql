CREATE TABLE _bench_pad (id INT);
CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount INT, status TEXT, priority INT, quantity INT, discount INT, tax INT, shipping INT, created_at INT, folded TEXT COLLATE "C");
