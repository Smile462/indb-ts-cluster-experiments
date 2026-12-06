function external_worker(inbox)
  pkg load statistics;
  fprintf('@@READY\n');fflush(stdout);
  while true
    while ~exist(inbox,'file'),pause(0.05);end
    r=jsondecode(fileread(inbox));delete(inbox);
    if isfield(r,'action') && strcmp(r.action,'quit'),break;end
    musla85(r.source,r.k,r.seed,r.out);
    fprintf('@@DONE\n');fflush(stdout);
  end
end
