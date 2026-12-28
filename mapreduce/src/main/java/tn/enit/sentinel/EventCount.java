package tn.enit.sentinel;

import java.io.IOException;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.CombineTextInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Compte les événements bruts par source et par jour.
 * Usage : hadoop jar event-count.jar tn.enit.sentinel.EventCount [-D sentinel.combiner=false] BASE SORTIE
 */
public class EventCount extends Configured implements Tool {
    static final String[] SOURCES = {"web_access", "auth_events", "network_flows"};

    public abstract static class SourceMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);
        private final Text key = new Text();
        abstract String source();
        @Override
        protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
            key.set(source() + "\t" + DayExtractor.day(source(), value.toString()));
            ctx.write(key, ONE);
        }
    }
    public static class WebMapper extends SourceMapper { String source() { return "web_access"; } }
    public static class AuthMapper extends SourceMapper { String source() { return "auth_events"; } }
    public static class FlowMapper extends SourceMapper { String source() { return "network_flows"; } }

    /**
     * La somme est associative et commutative : la même classe sert de combiner.
     * Il ramène des millions de paires (clé, 1) à quelques dizaines par mapper avant le shuffle.
     */
    public static class SumReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable out = new LongWritable();
        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context ctx)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable v : values) sum += v.get();
            out.set(sum);
            ctx.write(key, out);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) { System.err.println("Usage: EventCount BASE SORTIE"); return 2; }
        Job job = Job.getInstance(getConf(), "sentinel-event-count");
        job.setJarByClass(EventCount.class);
        // Un fichier par jour et par source : on regroupe les petits fichiers dans un même split.
        Class<?>[] mappers = {WebMapper.class, AuthMapper.class, FlowMapper.class};
        for (int i = 0; i < SOURCES.length; i++) {
            org.apache.hadoop.mapreduce.lib.input.MultipleInputs.addInputPath(job,
                new Path(args[0], SOURCES[i] + "/dt=*"), CombineTextInputFormat.class,
                mappers[i].asSubclass(Mapper.class));
        }
        CombineTextInputFormat.setMaxInputSplitSize(job, 128L * 1024 * 1024);
        if (getConf().getBoolean("sentinel.combiner", true)) job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        Path out = new Path(args[1]);
        out.getFileSystem(getConf()).delete(out, true);
        FileOutputFormat.setOutputPath(job, out);
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new EventCount(), args));
    }
}
