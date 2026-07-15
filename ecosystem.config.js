module.exports = {
  apps: [
    {
      name: 'ai-kafka',
      script: 'src/index.js',
      cwd: '/home/sumarto/projects/dev/ai_kafka',
      instances: 1,
      exec_mode: 'fork',
      env: {
        NODE_ENV: 'production',
        PORT: 3002,
      },
      env_file: '.env',
      log_date_format: 'YYYY-MM-DD HH:mm:ss Z',
      error_file: './logs/err.log',
      out_file: './logs/out.log',
      merge_logs: true,
      max_restarts: 10,
      restart_delay: 5000,
      watch: false,
    },
  ],
};
