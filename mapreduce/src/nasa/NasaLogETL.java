package nasa;

// =====================================================================================
// MapReduce pipeline: batched ETL + Q1-Q3 for the NASA HTTP logs           (Phase 2)
//
// Run by the controller as:
//   hadoop jar mapreduce/nasa-mr.jar nasa.NasaLogETL <batches_dir> <out_dir>
// (bash mapreduce/run_mr.sh <batches_dir> <out_dir> builds the jar first if needed)
//
// Rules:    spec/parsing_rules.md        (same three regexes as Pig / Hive / MongoDB)
// Outputs:  spec/output_contract.md §3   (tab-separated, no header, part-r-* files)
//
// Job 1  "parse + aggregate"  (one pass over every batch file)
//   map     : raw line -> R1/R2/R3/R4/R5 parsing -> emits TAGGED keys, one per query:
//               B  <batch_id>              -> (1, malformed)          batch_stats
//               Q1 <log_date> <status>     -> (1, bytes)              Q1
//               Q2 <resource_path>         -> (bytes, host)           Q2 (all paths)
//               Q3 <log_date> <hh>         -> (is_error, host)        Q3
//   combine : sums B and Q1 partials locally (saves shuffle), passes Q2/Q3 values through
//   reduce  : per key: counts/sums, distinct hosts via a HashSet of the hosts for that ONE key
//             -> MultipleOutputs: batch_stats/, q1/, q3/, q2all/ (every path, not yet top-20)
// Job 2  "top 20"  (classic MapReduce Top-N pattern)
//   map     : keeps a local top-20 of q2_all (count desc, path asc), emits it in cleanup()
//   reduce  : single reducer merges the local lists -> global top-20 -> q2/
// =====================================================================================

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class NasaLogETL extends Configured implements Tool {

    // ---- R1-R3 regexes, character for character the same as spec/parsing_rules.md ----
    static final Pattern LINE = Pattern.compile("^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] \"(.*)\" (\\d{3}) (\\S+)$");
    static final Pattern TS = Pattern.compile("^(\\d{2})/([A-Za-z]{3})/(\\d{4}):(\\d{2}):(\\d{2}):(\\d{2}) ([+-]\\d{4})$");
    static final Pattern REQ = Pattern.compile("^\\s*(\\S+)\\s+(\\S+)(?:\\s+(\\S+))?.*$");
    static final Pattern DIGITS = Pattern.compile("\\d+");
    static final Pattern BATCH_FILE = Pattern.compile("batch_(\\d+)\\.log");
    static final String[] MONTHS = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
                                    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};

    /** Structured record (the fields required by the project statement). */
    static final class Record {
        String host, timestamp, logDate, httpMethod, resourcePath, protocolVersion;
        int logHour, statusCode;
        long bytesTransferred;
    }

    /** R1-R5. Returns null when the record is malformed. */
    static Record parse(String line) {
        Matcher m = LINE.matcher(line);
        if (!m.matches()) return null;                                   // R5.1
        Matcher t = TS.matcher(m.group(2));
        if (!t.matches()) return null;                                   // R5.2 shape
        int month = -1;
        for (int i = 0; i < 12; i++) if (MONTHS[i].equals(t.group(2))) month = i + 1;
        if (month < 0) return null;                                      // R5.2 month
        Matcher r = REQ.matcher(m.group(3));
        if (!r.matches()) return null;                                   // R5.3
        String bytes = m.group(5);
        long nbytes;
        if (bytes.equals("-")) nbytes = 0L;                              // R4: '-' -> 0
        else if (DIGITS.matcher(bytes).matches()) nbytes = Long.parseLong(bytes);
        else return null;                                                // R5.4

        Record rec = new Record();
        rec.host = m.group(1);
        rec.timestamp = m.group(2);
        // R2: date/hour from string parts, no date parsing -> no timezone shift
        rec.logDate = t.group(3) + "-" + (month < 10 ? "0" : "") + month + "-" + t.group(1);
        rec.logHour = Integer.parseInt(t.group(4));
        rec.httpMethod = r.group(1);
        rec.resourcePath = r.group(2);
        rec.protocolVersion = r.group(3);                                // null when absent
        rec.statusCode = Integer.parseInt(m.group(4));
        rec.bytesTransferred = nbytes;
        return rec;
    }

    // =================================================================================
    // Job 1
    // =================================================================================
    public static class ParseMapper extends Mapper<LongWritable, Text, Text, Text> {
        private String batchId;
        private final Text k = new Text(), v = new Text();

        @Override
        protected void setup(Context ctx) {
            // batch_000007.log -> 000007 (zero-padded keeps the shuffle order numeric)
            String name = ((FileSplit) ctx.getInputSplit()).getPath().getName();
            Matcher b = BATCH_FILE.matcher(name);
            if (!b.find()) throw new IllegalArgumentException("not a batch file: " + name);
            batchId = String.format("%06d", Integer.parseInt(b.group(1)));
        }

        private void emit(Context ctx, String key, String val) throws IOException, InterruptedException {
            k.set(key);
            v.set(val);
            ctx.write(k, v);
        }

        @Override
        protected void map(LongWritable offset, Text line, Context ctx) throws IOException, InterruptedException {
            // Text.toString() decodes UTF-8 and replaces invalid bytes (rule R0)
            Record rec = parse(line.toString());
            emit(ctx, "B\t" + batchId, rec == null ? "1\t1" : "1\t0");   // every record counts
            if (rec == null) {
                ctx.getCounter("nasa", "malformed").increment(1);
                return;                                                  // not in Q1-Q3
            }
            ctx.getCounter("nasa", "valid").increment(1);
            boolean err = rec.statusCode >= 400 && rec.statusCode <= 599;
            emit(ctx, "Q1\t" + rec.logDate + "\t" + rec.statusCode, "1\t" + rec.bytesTransferred);
            emit(ctx, "Q2\t" + rec.resourcePath, rec.bytesTransferred + "\t" + rec.host);
            emit(ctx, "Q3\t" + rec.logDate + "\t" + String.format("%02d", rec.logHour),
                 (err ? "1\t" : "0\t") + rec.host);
        }
    }

    /** Pre-sums the additive B / Q1 values on the map side; Q2/Q3 values pass through unchanged. */
    public static class SumCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text v = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            String tag = key.toString().substring(0, 2);
            if (tag.startsWith("B") || tag.equals("Q1")) {
                long a = 0, b = 0;
                for (Text t : vals) {
                    String s = t.toString();
                    int tab = s.indexOf('\t');
                    a += Long.parseLong(s.substring(0, tab));
                    b += Long.parseLong(s.substring(tab + 1));
                }
                v.set(a + "\t" + b);
                ctx.write(key, v);
            } else {
                for (Text t : vals) ctx.write(key, t);
            }
        }
    }

    public static class AggReducer extends Reducer<Text, Text, Text, NullWritable> {
        private MultipleOutputs<Text, NullWritable> out;
        private final Text row = new Text();

        @Override
        protected void setup(Context ctx) {
            out = new MultipleOutputs<>(ctx);
        }

        private void write(String name, String line) throws IOException, InterruptedException {
            row.set(line);
            out.write(name, row, NullWritable.get(), (name.equals("batchstats") ? "batch_stats" : name) + "/part");
        }

        @Override
        protected void reduce(Text key, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            String[] k = key.toString().split("\t", -1);
            switch (k[0]) {
                case "B": {                                   // batch_id, record_count, malformed_count
                    long n = 0, bad = 0;
                    for (Text t : vals) {
                        String[] p = t.toString().split("\t");
                        n += Long.parseLong(p[0]);
                        bad += Long.parseLong(p[1]);
                    }
                    write("batchstats", Integer.parseInt(k[1]) + "\t" + n + "\t" + bad);
                    break;
                }
                case "Q1": {                                  // log_date, status, request_count, total_bytes
                    long n = 0, bytes = 0;
                    for (Text t : vals) {
                        String[] p = t.toString().split("\t");
                        n += Long.parseLong(p[0]);
                        bytes += Long.parseLong(p[1]);
                    }
                    write("q1", k[1] + "\t" + k[2] + "\t" + n + "\t" + bytes);
                    break;
                }
                case "Q2": {                                  // path, request_count, total_bytes, distinct_hosts
                    long n = 0, bytes = 0;
                    HashSet<String> hosts = new HashSet<>();
                    for (Text t : vals) {
                        String s = t.toString();
                        int tab = s.indexOf('\t');
                        n++;
                        bytes += Long.parseLong(s.substring(0, tab));
                        hosts.add(s.substring(tab + 1));
                    }
                    write("q2all", k[1] + "\t" + n + "\t" + bytes + "\t" + hosts.size());
                    break;
                }
                case "Q3": {                                  // date, hour, errors, total, rate, err_hosts
                    long errors = 0, total = 0;
                    HashSet<String> errHosts = new HashSet<>();
                    for (Text t : vals) {
                        String s = t.toString();
                        total++;
                        if (s.charAt(0) == '1') {
                            errors++;
                            errHosts.add(s.substring(2));
                        }
                    }
                    double rate = (double) errors / (double) total;   // unrounded (rule Q3)
                    write("q3", k[1] + "\t" + Integer.parseInt(k[2]) + "\t" + errors + "\t" + total
                            + "\t" + rate + "\t" + errHosts.size());
                    break;
                }
                default:
                    throw new IOException("unknown key tag " + k[0]);
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            out.close();
        }
    }

    // =================================================================================
    // Job 2: Top-20 resources (count desc, path asc)
    // =================================================================================
    static final int TOP_N = 20;

    /** q2all row "path \t count \t bytes \t hosts", ordered by count desc then path asc. */
    static final class Q2Row implements Comparable<Q2Row> {
        final String path, line;
        final long count;

        Q2Row(String line) {
            String[] p = line.split("\t", -1);
            this.line = line;
            this.path = p[0];
            this.count = Long.parseLong(p[1]);
        }

        @Override
        public int compareTo(Q2Row o) {
            if (count != o.count) return count > o.count ? -1 : 1;
            return path.compareTo(o.path);
        }
    }

    static void keepTop(TreeSet<Q2Row> top, Q2Row r) {
        top.add(r);
        if (top.size() > TOP_N) top.pollLast();
    }

    public static class TopMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private final TreeSet<Q2Row> top = new TreeSet<>();

        @Override
        protected void map(LongWritable off, Text line, Context ctx) {
            if (line.getLength() > 0) keepTop(top, new Q2Row(line.toString()));
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Q2Row r : top) ctx.write(NullWritable.get(), new Text(r.line));
        }
    }

    public static class TopReducer extends Reducer<NullWritable, Text, Text, NullWritable> {
        @Override
        protected void reduce(NullWritable k, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            TreeSet<Q2Row> top = new TreeSet<>();
            for (Text t : vals) keepTop(top, new Q2Row(t.toString()));
            for (Q2Row r : top) ctx.write(new Text(r.line), NullWritable.get());
        }
    }

    // =================================================================================
    // Driver
    // =================================================================================
    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: hadoop jar nasa-mr.jar nasa.NasaLogETL <batches_dir> <out_dir>");
            return 2;
        }
        Configuration conf = getConf();
        Path batches = new Path(args[0]);
        Path out = new Path(args[1]);
        Path tmp = new Path(out, "_job1");
        FileSystem fs = out.getFileSystem(conf);
        fs.mkdirs(out);
        fs.delete(tmp, true);

        // ---------- Job 1 ----------
        Job j1 = Job.getInstance(conf, "nasa-etl parse+aggregate");
        j1.setJarByClass(NasaLogETL.class);
        j1.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(j1, batches);
        j1.setMapperClass(ParseMapper.class);
        j1.setCombinerClass(SumCombiner.class);
        j1.setReducerClass(AggReducer.class);
        j1.setMapOutputKeyClass(Text.class);
        j1.setMapOutputValueClass(Text.class);
        j1.setOutputKeyClass(Text.class);
        j1.setOutputValueClass(NullWritable.class);
        j1.setNumReduceTasks(conf.getInt("nasa.reducers", 1));
        LazyOutputFormat.setOutputFormatClass(j1, TextOutputFormat.class);   // no empty default part files
        for (String n : new String[]{"batchstats", "q1", "q2all", "q3"})
            MultipleOutputs.addNamedOutput(j1, n, TextOutputFormat.class, Text.class, NullWritable.class);
        FileOutputFormat.setOutputPath(j1, tmp);
        if (!j1.waitForCompletion(true)) return 1;

        // ---------- Job 2 ----------
        Path q2 = new Path(out, "q2");
        fs.delete(q2, true);
        Job j2 = Job.getInstance(conf, "nasa-etl q2 top20");
        j2.setJarByClass(NasaLogETL.class);
        FileInputFormat.addInputPath(j2, new Path(tmp, "q2all"));
        j2.setMapperClass(TopMapper.class);
        j2.setReducerClass(TopReducer.class);
        j2.setMapOutputKeyClass(NullWritable.class);
        j2.setMapOutputValueClass(Text.class);
        j2.setOutputKeyClass(Text.class);
        j2.setOutputValueClass(NullWritable.class);
        j2.setNumReduceTasks(1);                       // global top-N needs one reducer
        FileOutputFormat.setOutputPath(j2, q2);
        if (!j2.waitForCompletion(true)) return 1;

        // ---------- move job-1 outputs into place: out/{q1,q3,batch_stats}/part-r-* ----------
        for (String n : new String[]{"q1", "q3", "batch_stats"}) {
            Path dst = new Path(out, n);
            fs.delete(dst, true);
            fs.mkdirs(dst);
            for (FileStatus f : fs.listStatus(new Path(tmp, n)))
                if (f.getPath().getName().startsWith("part-"))
                    fs.rename(f.getPath(), new Path(dst, f.getPath().getName()));
        }
        fs.delete(tmp, true);

        long valid = j1.getCounters().findCounter("nasa", "valid").getValue();
        long bad = j1.getCounters().findCounter("nasa", "malformed").getValue();
        System.out.println("NasaLogETL: 2 jobs done. Success! valid=" + valid + " malformed=" + bad);
        return 0;
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.setIfUnset("fs.defaultFS", "file:///");
        conf.setIfUnset("mapreduce.framework.name", "local");
        System.exit(ToolRunner.run(conf, new NasaLogETL(), args));
    }
}
