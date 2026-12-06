import java.nio.file.*;
import java.nio.ByteBuffer;
import java.util.*;
import com.google.gson.*;
import org.apache.iotdb.tsfile.read.TsFileSequenceReader;
import org.apache.iotdb.tsfile.read.common.Chunk;
import org.apache.iotdb.tsfile.file.MetaMarker;
import org.apache.iotdb.tsfile.file.header.PageHeader;
import org.apache.iotdb.tsfile.file.metadata.ChunkMetadata;

public final class JournalInspect {
  public static void main(String[] args) throws Exception {
    JsonArray chunks=new JsonArray();long pageBytes=0,chunkBytes=0;
    try(java.util.stream.Stream<Path> stream=Files.walk(Paths.get(args[0]))) {
      for(Path file:(Iterable<Path>)stream.filter(p->p.toString().endsWith(".tsfile"))::iterator) {
        try(TsFileSequenceReader reader=new TsFileSequenceReader(file.toString())) {
          for(String device:reader.getAllDevices())for(List<ChunkMetadata> list:reader.readChunkMetadataInDevice(device).values())for(ChunkMetadata meta:list) {
            Chunk chunk=reader.readMemChunk(meta);ByteBuffer buffer=chunk.getData();JsonObject item=new JsonObject();JsonArray pages=new JsonArray();
            chunkBytes+=meta.getStatistics().getSerializedSize();
            long count=0;while(buffer.remaining()>0) {
              int start=buffer.position();
              PageHeader h=((byte)(chunk.getHeader().getChunkType()&0x3F))==MetaMarker.ONLY_ONE_PAGE_CHUNK_HEADER?
                PageHeader.deserializeFrom(buffer,meta.getStatistics()):PageHeader.deserializeFrom(buffer,chunk.getHeader().getDataType());
              pageBytes+=buffer.position()-start;JsonObject page=new JsonObject();page.addProperty("a",h.getStartTime());page.addProperty("b",h.getEndTime());page.addProperty("points",h.getNumOfValues());pages.add(page);count+=h.getNumOfValues();
              buffer.position(buffer.position()+h.getCompressedSize());
            }
            if(count!=meta.getNumOfPoints())throw new IllegalStateException("Chunk/page point count differs: "+count+"/"+meta.getNumOfPoints());
            item.addProperty("file",file.toString());item.addProperty("a",meta.getStartTime());item.addProperty("b",meta.getEndTime());item.addProperty("points",count);item.add("pages",pages);
            item.addProperty("k_weight",Arrays.stream(meta.getStatistics().idx).filter(x->x>=0).sum());
            if(meta.getStatistics().idx[0]==Integer.MIN_VALUE){int total=0;for(int c=0;c<Integer.parseInt(args[2]);c++)total+=meta.getStatistics().idx[c+1];item.addProperty("k_weight",total);}
            item.addProperty("m_weight",Arrays.stream(meta.getStatistics().edCounts).sum());chunks.add(item);
          }
        }
      }
    }
    JsonObject out=new JsonObject();out.add("chunks",chunks);out.addProperty("page_header_bytes",pageBytes);out.addProperty("chunk_metadata_bytes",chunkBytes);
    Files.writeString(Paths.get(args[1]),new Gson().toJson(out));
  }
}
