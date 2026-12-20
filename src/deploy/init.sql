-- SplitStream Relational Database Schema
-- Auto-executed on PostgreSQL container initialization

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Users Table (SLA Entitlements)
CREATE TABLE IF NOT EXISTS users (
    user_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    email VARCHAR(255) UNIQUE NOT NULL,
    subscription_tier VARCHAR(50) NOT NULL DEFAULT 'free', -- 'free' or 'premium'
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 2. Video Jobs Table (Durable State)
CREATE TABLE IF NOT EXISTS video_jobs (
    job_id VARCHAR(100) PRIMARY KEY,
    user_id UUID REFERENCES users(user_id) ON DELETE SET NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'queued', -- 'queued', 'processing', 'completed', 'failed'
    processing_mode VARCHAR(50) NOT NULL, -- 'monolithic_direct', 'micro_chunk_scatter'
    sla_tier VARCHAR(50) NOT NULL DEFAULT 'free', -- 'free', 'premium'
    original_s3_key VARCHAR(500) NOT NULL,
    output_s3_prefix VARCHAR(500),
    total_processing_time FLOAT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMP WITH TIME ZONE
);

-- 3. Video Metadata Table (Features & ML Inference Decisions)
CREATE TABLE IF NOT EXISTS video_metadata (
    metadata_id SERIAL PRIMARY KEY,
    job_id VARCHAR(100) UNIQUE NOT NULL REFERENCES video_jobs(job_id) ON DELETE CASCADE,
    duration FLOAT NOT NULL,
    bitrate BIGINT NOT NULL,
    codec VARCHAR(50) NOT NULL,
    resolution VARCHAR(50) NOT NULL,
    width INT NOT NULL,
    height INT NOT NULL,
    fps FLOAT NOT NULL,
    file_size BIGINT NOT NULL,
    bits_per_pixel_frame FLOAT NOT NULL,
    compute_score FLOAT NOT NULL,
    recommended_chunk_sec INT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 4. Chunks Table (Optional Batch-Flushed Performance Analytics)
CREATE TABLE IF NOT EXISTS chunks (
    chunk_id SERIAL PRIMARY KEY,
    job_id VARCHAR(100) REFERENCES video_jobs(job_id) ON DELETE CASCADE,
    chunk_number INT NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'completed',
    worker_id VARCHAR(100),
    s3_input_key VARCHAR(500),
    processing_time FLOAT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_job_chunk UNIQUE (job_id, chunk_number)
);

-- Seed default test users
INSERT INTO users (email, subscription_tier) VALUES 
('alice@example.com', 'premium'),
('bob@example.com', 'free')
ON CONFLICT (email) DO NOTHING;

-- 5. COVT-Inspired Historical Transcoding Profiles (Core Minimization Analytics)
CREATE TABLE IF NOT EXISTS transcode_profiles (
    profile_id SERIAL PRIMARY KEY,
    resolution VARCHAR(50) NOT NULL,
    codec VARCHAR(50) NOT NULL,
    bppf_bucket VARCHAR(20) NOT NULL, -- 'low', 'medium', 'high'
    avg_chunk_duration FLOAT NOT NULL,
    avg_processing_time FLOAT NOT NULL,
    transcoding_time_factor FLOAT NOT NULL, -- avg_processing_time / avg_chunk_duration
    speedup_factor FLOAT NOT NULL,          -- avg_chunk_duration / avg_processing_time
    total_chunks_sampled INT NOT NULL DEFAULT 1,
    last_calibrated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_profile UNIQUE (resolution, codec, bppf_bucket)
);
