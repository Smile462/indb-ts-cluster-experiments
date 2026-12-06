#include "rocksdb/store.h"
#include <chrono>
#include <cmath>
#include <fstream>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
int main(int argc,char** argv) {
  try {
    if(argc!=2)throw std::runtime_error("expected DB path");
    auto store=indb::Store::Open(argv[1]);
    std::cout << "@@READY" << std::endl;
    for(std::string line;std::getline(std::cin,line);) {
      if(line=="QUIT")break;
      std::istringstream input(line);std::string method,output;indb::QueryOptions q;
      if(!(input>>method>>q.t0>>q.t1>>q.theta_page>>q.theta_chunk>>std::quoted(output)))throw std::runtime_error("invalid request");
      q.ds=1;q.level=method.rfind("Chunk",0)==0?indb::Level::Chunk:indb::Level::Page;
      const auto begin=std::chrono::steady_clock::now();
      indb::QueryResult r;
      if(method=="Raw-K")r=store->KShapeRaw(q);
      else if(method=="Raw-M")r=store->MShapeRaw(q);
      else if(method=="Page-K"||method=="Chunk-K")r=store->KShape(q);
      else if(method=="Page-M"||method=="Chunk-M")r=store->MShape(q);
      else throw std::runtime_error("unknown method");
      const double engine=std::chrono::duration<double>(std::chrono::steady_clock::now()-begin).count();
      for(const auto& row:r.centers)for(double x:row)if(!std::isfinite(x))throw std::runtime_error("nonfinite center");
      const double seconds=std::chrono::duration<double>(std::chrono::steady_clock::now()-begin).count();
      std::ofstream out(output);out<<std::setprecision(17);
      if(!out)throw std::runtime_error("cannot open output");
      for(const auto& row:r.centers){for(size_t j=0;j<row.size();++j){if(j)out<<'\t';out<<row[j];}out<<'\n';}out.close();
      std::ofstream result(std::filesystem::path(output).parent_path()/"result.json");
      result<<std::setprecision(17)<<"{\"query_seconds\":"<<seconds<<",\"engine_query_seconds\":"<<engine
            <<",\"engine_timer_source\":\"steady_clock around native Store query; before result validation/output\",\"engine_timer_scope\":\"embedded_database_query_execution\"}\n";result.close();
      std::cout<<"@@DONE"<<std::endl;
    }
  }catch(const std::exception& e){std::cerr<<e.what()<<std::endl;return 1;}
}
