# Security

This document outlines the security measures implemented in the async-pgmq gem and provides best practices for secure usage.

## Security Measures

### 1. SQL Injection Protection

The async-pgmq gem implements multiple layers of protection against SQL injection attacks:

#### Parameterized Queries

**All SQL queries use PostgreSQL's parameterized query system** (`$1`, `$2`, etc.) through the `pg` gem's `exec_params` method. This ensures that user-provided data is never directly interpolated into SQL strings.

**Example:**
```ruby
# SAFE - Uses parameterized query
SQL.send("my_queue", message_json)
# Returns: ["SELECT pgmq.send($1, $2::jsonb)", ["my_queue", message_json]]

# The pg gem executes this safely:
conn.exec_params("SELECT pgmq.send($1, $2::jsonb)", ["my_queue", message_json])
```

All SQL generation methods in `lib/pgmq/sql.rb` follow this pattern, returning a tuple of `[sql_string, params_array]`.

#### Queue Name Validation

Queue names are strictly validated using a regex pattern that only allows:
- Letters (a-z, A-Z)
- Numbers (0-9)
- Underscores (_)
- Must start with a letter or underscore

**Invalid queue names are rejected** with an `InvalidQueueNameError` before any SQL is executed.

```ruby
# SAFE - Valid queue name
client.create_queue("user_tasks")  # ✓

# REJECTED - Invalid characters
client.create_queue("'; DROP TABLE users; --")  # ✗ Raises InvalidQueueNameError
client.create_queue("queue-name")  # ✗ Raises InvalidQueueNameError
client.create_queue("123_queue")   # ✗ Raises InvalidQueueNameError (starts with number)
```

The validation regex is: `/\A[a-zA-Z_][a-zA-Z0-9_]*\z/`

#### JSON Encoding

Message content is **automatically JSON-encoded** using the `Oj` gem before being sent to PostgreSQL. This provides:

1. **Type safety**: Messages are validated as proper JSON before database insertion
2. **Automatic escaping**: Special characters, quotes, and backslashes are properly escaped
3. **Unicode support**: Full UTF-8 support including emojis and international characters

```ruby
# All of these are safely encoded:
queue.send({ payload: "'; DROP TABLE users; --" })
queue.send({ text: "Quotes: \"hello\" 'world'" })
queue.send({ emoji: "🔒🛡️" })
queue.send({ unicode: "世界 مرحبا" })
```

### 2. Type Safety

PostgreSQL's strong typing system provides an additional security layer:

- **Explicit type casting**: Queries use explicit casts (`::text`, `::jsonb`, `::integer`, `::bigint`)
- **Type validation**: PostgreSQL validates that parameters match expected types
- **Prevents type confusion attacks**: Invalid type conversions are rejected

```ruby
# PostgreSQL validates these types:
SQL.send_with_delay(queue, message, delay)
# Returns: ["SELECT pgmq.send($1::text, $2::jsonb, $3::integer)", [queue, message, delay]]
```

### 3. Connection Security

- **Connection pooling**: Connections are managed through `async-pool` to prevent resource exhaustion
- **Error handling**: Connection errors are properly caught and wrapped in `ConnectionError`
- **Health checks**: Connections are validated before reuse with `alive?` checks

## What We Protect Against

### ✓ Protected Attack Vectors

1. **SQL Injection in Queue Names**
   - Malicious queue names are rejected by validation
   - Example: `'; DROP TABLE users; --` → `InvalidQueueNameError`

2. **SQL Injection in Message Content**
   - JSON encoding prevents SQL injection through message payloads
   - Example: `{ sql: "'; DELETE FROM messages" }` → Safely stored as JSON text

3. **SQL Injection in Parameters**
   - All numeric parameters (vt, limit, delay, msg_id) use parameterized queries
   - Type casting prevents type confusion attacks

4. **Command Injection**
   - No system calls or shell commands are executed
   - All operations use PostgreSQL functions

5. **Unicode/Encoding Attacks**
   - Full UTF-8 support through JSON encoding
   - Special characters are properly escaped

6. **Second-Order SQL Injection**
   - Data retrieved from the database is JSON-parsed, not executed
   - Message content is never used in SQL queries

### ✗ Out of Scope

1. **Database-level security**: Users must configure PostgreSQL authentication, SSL/TLS, and access controls
2. **Network security**: Transport layer security must be configured separately
3. **Application-level authorization**: The gem does not implement user permissions or access control
4. **Rate limiting**: Must be implemented at the application level
5. **DDoS protection**: Should be handled by infrastructure/network layers

## Best Practices for Users

### 1. Database Connection Security

**Always use secure connection strings:**

```ruby
# Good - Uses SSL/TLS
client = PGMQ::Client.new(
  database_url: "postgres://user:pass@host/db?sslmode=require"
)

# Better - Uses environment variables
client = PGMQ::Client.new(
  database_url: ENV["DATABASE_URL"]
)
```

**Never hardcode credentials:**
- Use environment variables for database URLs
- Use secret management systems (AWS Secrets Manager, HashiCorp Vault, etc.)
- Rotate credentials regularly

### 2. Queue Names

**Use safe, predictable queue names:**

```ruby
# Good
client.create_queue("user_notifications")
client.create_queue("background_jobs")
client.create_queue("_internal_queue")

# Bad - Don't use user input directly as queue names
user_input = params[:queue_name]  # Could be malicious
client.create_queue(user_input)   # Don't do this!

# Better - Validate or use a whitelist
ALLOWED_QUEUES = %w[notifications jobs events]
queue_name = ALLOWED_QUEUES.include?(user_input) ? user_input : "default"
client.create_queue(queue_name)
```

### 3. Message Content

**Messages are automatically secured through JSON encoding**, but follow these guidelines:

```ruby
# Safe - The gem handles encoding
queue.send({ user_data: untrusted_input })

# Note: Sensitive data is NOT encrypted
# If you need encryption, encrypt before sending:
encrypted = encrypt(sensitive_data)
queue.send({ data: encrypted })
```

**Do not include sensitive information** unless:
- Your PostgreSQL connection uses SSL/TLS
- Your database is properly secured with access controls
- You understand your compliance requirements (GDPR, HIPAA, etc.)

### 4. Error Handling

**Handle errors appropriately:**

```ruby
begin
  queue = client.create_queue(user_provided_name)
rescue PGMQ::InvalidQueueNameError => e
  # Don't expose internal errors to users
  logger.warn("Invalid queue name attempted: #{e.message}")
  render json: { error: "Invalid queue name" }, status: 400
rescue PGMQ::ConnectionError => e
  # Log and handle gracefully
  logger.error("Database connection failed: #{e.message}")
  render json: { error: "Service temporarily unavailable" }, status: 503
end
```

### 5. Connection Management

**Always close connections:**

```ruby
# Good - Explicit cleanup
client = PGMQ::Client.new(database_url: ENV["DATABASE_URL"])
begin
  # Use client
ensure
  client.close
end

# Better - Use blocks if your code supports it
def with_pgmq_client
  client = PGMQ::Client.new(database_url: ENV["DATABASE_URL"])
  yield client
ensure
  client.close
end
```

### 6. Input Validation

**Validate numeric parameters:**

```ruby
# Validate user inputs
vt = params[:vt].to_i
vt = 30 if vt <= 0 || vt > 3600  # Clamp to reasonable range

limit = params[:limit].to_i
limit = 10 if limit <= 0 || limit > 100  # Prevent abuse

queue.read(vt: vt, limit: limit)
```

### 7. Monitoring and Logging

**Log security-relevant events:**

```ruby
# Log queue creation/deletion
logger.info("Queue created: #{queue_name} by user #{current_user.id}")

# Log unusual patterns
if queue.metrics["queue_length"] > 10000
  logger.warn("Queue #{queue_name} has excessive backlog")
end

# Don't log sensitive message content
logger.info("Message sent to #{queue_name}")  # Good
logger.info("Message: #{message.inspect}")     # Bad - may contain PII
```

### 8. Database Permissions

**Use the principle of least privilege:**

```sql
-- Create a dedicated PostgreSQL user for your application
CREATE USER pgmq_app WITH PASSWORD 'secure_password';

-- Grant only necessary permissions
GRANT USAGE ON SCHEMA pgmq TO pgmq_app;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgmq TO pgmq_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA pgmq TO pgmq_app;

-- Don't grant SUPERUSER or unnecessary privileges
```

## Security Testing

The gem includes comprehensive security tests in `test/security/test_sql_injection.rb` that verify:

- Queue name validation against SQL injection patterns
- Message content handling with malicious payloads
- Parameter injection protection
- Unicode and special character handling
- Parameterized query usage across all SQL functions

**Run security tests:**

```bash
bundle exec rake test TEST=test/security/test_sql_injection.rb
```

## Reporting Security Issues

If you discover a security vulnerability in async-pgmq, please report it privately:

1. **Do not** open a public GitHub issue
2. Email the maintainers directly (see README for contact info)
3. Include:
   - Description of the vulnerability
   - Steps to reproduce
   - Potential impact
   - Suggested fix (if any)

We will respond within 48 hours and work with you to address the issue.

## Security Checklist

- [ ] Database connection uses SSL/TLS (`sslmode=require`)
- [ ] Credentials stored in environment variables or secret manager
- [ ] Queue names validated or use whitelist
- [ ] Sensitive data encrypted before sending (if needed)
- [ ] Error messages don't expose internal details to users
- [ ] Connections properly closed in all code paths
- [ ] Database user has minimal necessary permissions
- [ ] Security events logged appropriately
- [ ] Numeric inputs validated and clamped
- [ ] Security tests passing

## References

- [PostgreSQL Security](https://www.postgresql.org/docs/current/security.html)
- [OWASP SQL Injection Prevention](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html)
- [Ruby Security Best Practices](https://github.com/brunofacca/zen-rails-security-checklist)

## Version History

- **v0.1.0** (Initial release): Comprehensive SQL injection protection with parameterized queries and queue name validation
