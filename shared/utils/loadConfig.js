function loadConfig(schema, serviceName, env = process.env) {
     const parsed = schema.safeParse(env);

     if (!parsed.success) {
          const problems = parsed.error.issues
               .map((issue) => {
                    const key = issue.path.join('.') || '(root)';
                    const missing = issue.path.length > 0 && env[issue.path[0]] === undefined;
                    return `  - ${key}: ${missing ? 'Required (not set)' : issue.message}`;
               })
               .join('\n');

          console.error(`\n❌ Invalid configuration for ${serviceName}:\n${problems}\n`);
          process.exit(1);
     }

     return parsed.data;
}

/** "b1:9092, b2:9092" -> ['b1:9092', 'b2:9092'] */
const splitList = (value) =>
     String(value)
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean);

module.exports = { loadConfig, splitList };