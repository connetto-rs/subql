CREATE ROLE app_user LOGIN;
ALTER DEFAULT PRIVILEGES GRANT ALL PRIVILEGES ON TABLES TO app_user;
CREATE TABLE docs(id INTEGER PRIMARY KEY, owner TEXT, score INTEGER, project1 INTEGER, project2 INTEGER, project3 INTEGER, project4 INTEGER);CREATE TABLE members1(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));CREATE TABLE members2(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));CREATE TABLE members3(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));CREATE TABLE members4(project_id INTEGER, user_id TEXT, PRIMARY KEY(project_id, user_id));
