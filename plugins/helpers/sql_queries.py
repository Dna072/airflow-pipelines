class SqlQueries:
    staging_events_table_create = ("""
        DROP TABLE IF EXISTS staging_events;
        CREATE TABLE IF NOT EXISTS staging_events (
            artist text,
            auth text,
            first_name varchar(20),
            gender varchar(3),
            item_in_session integer,
            last_name varchar(20),
            length double precision,
            level varchar(10),
            location text,
            method varchar(5),
            page varchar(50),
            registration numeric(15),
            sessionid integer,
            song text,
            status integer,
            ts numeric(20),
            user_agent text,
            user_id integer
        )
        DISTSTYLE EVEN; -- staging tables for temporary processing only
    """)

    staging_songs_table_create = ("""
        DROP TABLE IF EXISTS staging_songs;
        CREATE TABLE IF NOT EXISTS staging_songs (
            num_songs integer,
            artist_id varchar(20),
            artist_latitude double precision,
            artist_longitude double precision,
            artist_location varchar(500),
            artist_name varchar(500),
            song_id varchar(50),
            title varchar(255),
            duration numeric(10,5),
            year integer
        )
        DISTSTYLE EVEN; -- staging tables for temporary processing only
    """)

    songplay_table_insert = ("""
        SELECT
                md5(events.sessionid || events.start_time) songplay_id,
                events.start_time, 
                events.user_id, 
                events.level, 
                songs.song_id, 
                songs.artist_id, 
                events.sessionid, 
                events.location, 
                events.user_agent
                FROM (SELECT TIMESTAMP 'epoch' + ts/1000 * interval '1 second' AS start_time, *
            FROM staging_events
            WHERE page='NextSong') events
            LEFT JOIN staging_songs songs
            ON events.song = songs.title
                AND events.artist = songs.artist_name
                AND events.length = songs.duration
    """)

    user_table_insert = ("""
        SELECT distinct user_id, first_name, last_name, gender, level
        FROM staging_events
        WHERE page='NextSong'
    """)

    song_table_insert = ("""
        SELECT distinct song_id, title, artist_id, year, duration
        FROM staging_songs
    """)

    artist_table_insert = ("""
        SELECT distinct artist_id, artist_name, artist_location, artist_latitude, artist_longitude
        FROM staging_songs
    """)

    time_table_insert = ("""
        SELECT start_time, extract(hour from start_time) as hour, extract(day from start_time) as day, extract(week from start_time) as week, 
               extract(month from start_time) as month, extract(year from start_time) as year, extract(dayofweek from start_time) as weekday
        FROM fact_songplays_table
    """)

    test_cases = [
        {
            "sql": "SELECT count(*) FROM dim_users_table WHERE user_id IS NULL;",
            "expected_result": 0,
            "description": "Check for null user_ids in dim_users_table"
        },
        {
            "sql": "SELECT COUNT(*) FROM dim_users_table;",
            "expected_result": 104,
            "description": "Check user count in dim_users_table"
        },
        {
            "sql": "SELECT COUNT(*) FROM fact_songplays_table WHERE user_id IS NULL;",
            "expected_result": 0,
            "description": "Ensure no NULL user_id in fact table"
        },
        {
            "sql": "SELECT count(*) FROM dim_artists_table WHERE artist_id IS NULL;",
            "expected_result": 0,
            "description": "Check for null artist_ids in dim_artists_table"
        },
        {
            "sql": "SELECT COUNT(*) FROM dim_artists_table;",
            "expected_result": 21754,
            "description": "Check artists count in dim_artists_table"
        },
    ]