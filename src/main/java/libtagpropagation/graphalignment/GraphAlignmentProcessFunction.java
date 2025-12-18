package libtagpropagation.graphalignment;

import kafka_messages.AlertData;
import kafka_messages.KafkaMessage;
import kafka_messages.NormalData;
import libtagpropagation.graphalignment.techniqueknowledgegraph.SeedNode;
import libtagpropagation.graphalignment.techniqueknowledgegraph.TechniqueKnowledgeGraph;
import libtagpropagation.graphalignment.techniqueknowledgegraph.TechniqueKnowledgeGraphSeedSearching;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import provenancegraph.*;

import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.io.*;
import java.util.*;

public class GraphAlignmentProcessFunction
        extends KeyedProcessFunction<UUID, AssociatedEvent, KafkaMessage>{

    private static final String knowledgeGraphPath = "TechniqueKnowledgeGraph/ManualCrafted";
    private transient ListState<TechniqueKnowledgeGraph> tkgList;
    private transient ValueState<TechniqueKnowledgeGraphSeedSearching> seedSearching;

    private transient ValueState<Boolean> isInitialized;
    private transient MapState<UUID, GraphAlignmentMultiTag> tagsCacheMap;
    public static int processEventCount = 0;
    public static int initTagCount = 0;
    public static int propagateTagCount = 0;
    public static int multiTagCount = 0;
    public static int tagCount = 0;
    public static int removeTagCount = 0;
    private Long lastTimeStamp;
    private String outPath;
    public  Long LastProcessTime;
    public Long StartProcessTime;

    @Override
    public void open(Configuration parameter) {
        ValueStateDescriptor<Boolean> isInitializedDescriptor =
                new ValueStateDescriptor<>("isInitialized", Boolean.class, false);
        this.isInitialized = getRuntimeContext().getState(isInitializedDescriptor);

        ListStateDescriptor<TechniqueKnowledgeGraph> tkgListDescriptor =
                new ListStateDescriptor<>("tkgListStatus", TechniqueKnowledgeGraph.class);
        this.tkgList = getRuntimeContext().getListState(tkgListDescriptor);

        ValueStateDescriptor<TechniqueKnowledgeGraphSeedSearching> seedSearchingDescriptor =
                new ValueStateDescriptor<>("seedSearching", TechniqueKnowledgeGraphSeedSearching.class, null);
        this.seedSearching = getRuntimeContext().getState(seedSearchingDescriptor);

        MapStateDescriptor<UUID, GraphAlignmentMultiTag> tagCacheStateDescriptor =
                new MapStateDescriptor<>("tagsCacheMap", UUID.class, GraphAlignmentMultiTag.class);
        tagsCacheMap = getRuntimeContext().getMapState(tagCacheStateDescriptor);
    }


    @Override
    public void processElement(AssociatedEvent associatedEvent,
                               KeyedProcessFunction<UUID, AssociatedEvent, KafkaMessage>.Context context,
                               Collector<KafkaMessage> collector) throws Exception {
        processEventCount++;
        tagCount = propagateTagCount + initTagCount;
        if (processEventCount % 100000 == 0){
            long currentTime = System.nanoTime();
            long elapsedTime = currentTime - StartProcessTime;
            double throughput = (double) processEventCount / (elapsedTime / 1_000_000_000.0);

            NormalData normalData = NormalData.newBuilder()
                    .setProcessEventCount(processEventCount)
                    .setTagCount(tagCount)
                    .setInitTagCount(initTagCount)
                    .setPropagateTagCount(propagateTagCount)
                    .setRemoveTagCount(removeTagCount)
                    .setTime(elapsedTime)
                    .setThroughput(throughput)
                    .build();
            collector.collect(KafkaMessage.newBuilder().setNormalData(normalData).build());
        }


        if (!this.isInitialized.value()){
            lastTimeStamp = associatedEvent.timeStamp;
            LastProcessTime = System.currentTimeMillis();
            StartProcessTime = System.nanoTime();
            init(knowledgeGraphPath);
            this.isInitialized.update(true);
            System.out.println("\nOnline Alignment start ......\n");
        }
        try {
            setRemoveTime(associatedEvent);
            List<AlertData> alerts = new ArrayList<>();
            tryInitGraphAlignmentTag(associatedEvent, alerts);
            propagateGraphAlignmentTag(associatedEvent, alerts);
            
            for (AlertData alert : alerts) {
                collector.collect(KafkaMessage.newBuilder().setAlertData(alert).build());
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void init(String knowledgeGraphPath) {
        try {
            loadTechniqueKnowledgeGraphList(knowledgeGraphPath);
            int count = 0;
            String out = "";
            for (TechniqueKnowledgeGraph tkg : this.tkgList.get()){
                count ++;
                out += tkg.techniqueName + "\n";
            }
            System.out.println("TKG 总数是 ：" + count + "\n" + out);
            this.seedSearching.update(new TechniqueKnowledgeGraphSeedSearching(this.tkgList.get()));

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void loadTechniqueKnowledgeGraphList(String kgFilesPath) throws Exception {
        File file = new File(kgFilesPath);
        File[] kgFileList = file.listFiles();
        assert kgFileList != null;
//        for (File kgFile : kgFileList) {
//            String kgFileName = kgFile.toString();
//            TechniqueKnowledgeGraph tkg = new TechniqueKnowledgeGraph(kgFileName);
//            this.tkgList.add(tkg);
//        }

        ArrayList<String> graphs = new ArrayList<>();
        for (File kgFile : kgFileList) {
            graphs.add(kgFile.toString());
        }
        graphs.sort(Comparator.comparing(str -> Integer.parseInt(str.split("\\\\")[2].split("_")[0])));

        int counter = 0;
        for (String kgFileName : graphs) {
            if (counter ++ > 11) return;
            TechniqueKnowledgeGraph tkg = new TechniqueKnowledgeGraph(kgFileName);
            this.tkgList.add(tkg);
        }
    }

    private GraphAlignmentMultiTag tryInitGraphAlignmentTag(AssociatedEvent associatedEvent, List<AlertData> alerts) throws Exception {
        Set<Tuple2<SeedNode, TechniqueKnowledgeGraph>> initTkgList = new HashSet<>();

        BasicNode sourceNode = associatedEvent.sourceNode;
        this.seedSearching.value().search(sourceNode);
        initTkgList.addAll(this.seedSearching.value().search(associatedEvent.sourceNode));

        // 记录到source上传播到sink上面
        initTkgList.addAll(this.seedSearching.value().search(associatedEvent));

        if (initTkgList.isEmpty()) return null;
        else {
            GraphAlignmentMultiTag multiTag = new GraphAlignmentMultiTag(initTkgList, associatedEvent.sourceNode.getNodeUUID(), associatedEvent.timeStamp);
            if (this.tagsCacheMap.contains(associatedEvent.sourceNode.getNodeUUID())) {
                this.tagsCacheMap.get(associatedEvent.sourceNode.getNodeUUID()).mergeMultiTag(multiTag, alerts);
            }
            else{
                this.tagsCacheMap.put(associatedEvent.sourceNode.getNodeUUID(), multiTag);
                multiTagCount ++;
            }
            return multiTag;
        }
    }

    private GraphAlignmentMultiTag propagateGraphAlignmentTag(AssociatedEvent associatedEvent, List<AlertData> alerts) throws Exception {
        GraphAlignmentMultiTag srcMultiTag = tagsCacheMap.get(associatedEvent.sourceNode.getNodeUUID());
        if (srcMultiTag != null) {
            if (srcMultiTag.getTagMap().size() == 0) {
                this.tagsCacheMap.remove(associatedEvent.sourceNode.getNodeUUID());
            }
            GraphAlignmentMultiTag sinkMultiTag = tagsCacheMap.get(associatedEvent.sinkNode.getNodeUUID());
            GraphAlignmentMultiTag newTags = srcMultiTag.propagate(associatedEvent, alerts);

            // merge tag
            if (sinkMultiTag == null) {
                if (newTags.getTagMap().size() > 0){
                    this.tagsCacheMap.put(associatedEvent.sinkNode.getNodeUUID(), newTags);
                    multiTagCount ++;
                }
            } else {
                sinkMultiTag.mergeMultiTag(newTags, alerts);
                newTags.mergeMultiTag(sinkMultiTag, alerts);
            }
        }
        return tagsCacheMap.get(associatedEvent.sinkNode.getNodeUUID());
    }

    @Override
    public String toString() {
        return "GraphAlignmentProcessFunction{" +
                "tkgList=" + tkgList +
                ", seedSearching=" + seedSearching +
                ", isInitialized=" + isInitialized +
                ", tagsCacheMap=" + tagsCacheMap +
                '}';
    }


    public void setRemoveTime(AssociatedEvent associatedEvent) throws Exception {
        if (associatedEvent.timeStamp > lastTimeStamp + (6 * 3600000000000L)){
            lastTimeStamp = associatedEvent.timeStamp;

            //remove out of tag data
            Iterator<Map.Entry<UUID, GraphAlignmentMultiTag>> iteratorMultiTags = tagsCacheMap.entries().iterator();
            while(iteratorMultiTags.hasNext()){
                Map.Entry<UUID, GraphAlignmentMultiTag> entry = iteratorMultiTags.next();
                Iterator<Map.Entry<String, GraphAlignmentTag>> iteratorTags = entry.getValue().getTagMap().entrySet().iterator();
                while(iteratorTags.hasNext()){
                    Map.Entry<String, GraphAlignmentTag> tagEntry = iteratorTags.next();
                    if (tagEntry.getValue().getLastAccessTime() + (6 * 3600000000000L) < associatedEvent.timeStamp) {
                        iteratorTags.remove();
                    }
                }
            }
        }

        // statistic active tags
        statisticOfActiveTags();
    }

    public void statisticOfActiveTags() throws Exception {
        if (System.currentTimeMillis() < LastProcessTime + 1000L) return ;

        LastProcessTime = System.currentTimeMillis();
        StringBuilder activeTagStatistic = new StringBuilder();
        Integer counter = 0;
        for (Map.Entry<UUID, GraphAlignmentMultiTag> entry : tagsCacheMap.entries()){
            counter += entry.getValue().getTagMap().size();
        }
        activeTagStatistic.append(counter).append("\n");

        if (Objects.isNull(outPath)) {
            outPath = "C:\\Users\\31329\\Desktop\\" + System.currentTimeMillis() + ".txt";
        }
        File file = new File(outPath);
        BufferedWriter outWriter = new BufferedWriter(new FileWriter(file, true));
        outWriter.write(activeTagStatistic.toString());
        outWriter.flush();
        outWriter.close();

    }

}


