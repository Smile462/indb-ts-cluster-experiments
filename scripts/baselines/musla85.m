function musla85(source, k, seed, output_dir)
  % Reference MUSLA learner, with Octave-compatible I/O and graph components.
  pkg load statistics;
  here = fileparts(mfilename('fullpath'));
  addpath(fullfile(here, 'adapted', 'musla', 'functions'));
  rng(seed, 'twister');
  timer = tic();
  DT = dlmread(source, '\t');
  if any(~isfinite(DT(:))), error('Nonfinite input'); end
  [N, L] = size(DT); nD=L+1;
  min_value=min(DT(:));max_value=max(DT(:));
  if max_value<=min_value,error('Constant dataset');end
  DT=(DT-min_value)/(max_value-min_value);
  T{1,1}=[L*ones(N,1),DT];
  Parameter.num_view=1;Parameter.C=k;Parameter.alpha=-100;
  Parameter.routing_iter_num=3;Parameter.Imax=50;Parameter.eta=0.01;
  Parameter.epsilon=0.1;
  if N/k<20,Parameter.k_neigh=5;else,Parameter.k_neigh=15;end
  Parameter.k_neigh=min(Parameter.k_neigh,N-2);
  Parameter.lambda_0_determined=0;Parameter.islocal=1;
  Num_iter=30;Parameter.sigma1=1;Parameter.sigma2=1;
  Max_iter=15;Parameter.k=5;Parameter.Wv_determined=0;
  Parameter.Y_is_initialization=1;Parameter.fixed_attetions=0;
  Parameter.Lmin_space=[0.05,0.01,0.15,0.2,0.25,0.3,0.35,0.4,0.45,0.5];
  Parameter.R_space=[1,2,3];Parameter.lambda_space=[1e-4,1e-2,1,1e2,1e4];
  Lmin_j=3;Parameter.Lmin=floor(0.05*Lmin_j*nD);Parameter.R=3;
  Parameter.lambda_0=Parameter.lambda_space(5);
  for Rj_i=1:Parameter.R,Parameter.lambda_1(Rj_i)=Parameter.lambda_space(2);end
  Parameter.lambda_2=Parameter.lambda_space(1);
  initialization_shapelets;
  S_tp0=S_0_space{Lmin_j,Parameter.R,Parameter.k};
  S_tp0=[S_tp0(:,1),z_regularization(S_tp0(:,2:end))];
  for Rj_i=1:Parameter.R
    S_tp1{Rj_i,1}=S_tp0(Rj_i*Parameter.k-Parameter.k+1:Rj_i*Parameter.k,1:S_tp0(Rj_i*Parameter.k,1)+1);
  end
  gap=100;F_tp1=10000;F_t=F_tp1+1e10;wh_time=0;
  while gap>Parameter.epsilon && wh_time<Max_iter
    for Rj_i=1:Parameter.R
      Parameter.Att_views_b=zeros(Parameter.num_view,Parameter.k);
      Parameter.Att_views_fixed=Parameter.fixed_attetions*ones(Parameter.num_view,Parameter.k)/Parameter.num_view;
      [X_tp1{Rj_i,1},Xkj_tp1_skl{Rj_i,1},Parameter]=distance_timeseries_Cap_shapelets(T,S_tp1{Rj_i,1},Parameter);
    end
    [L_A_tp1,A_tp1,temp_A0_tp1,Y_tp1,distX_tp1,Wv,Parameter]=update_MUSLA_AY(X_tp1,Parameter,Num_iter);
    for Rj_i=1:Parameter.R
      [SS_tp1{Rj_i,1},XS_tp1{Rj_i,1},SSij_tp1_sil{Rj_i,1},Parameter]=shapelet_similarity(S_tp1{Rj_i,1},Parameter);
    end
    F_tp1=function_value_MUSLA_Simplify(X_tp1,distX_tp1,Y_tp1,L_A_tp1,A_tp1,SS_tp1,Parameter);
    gap=F_t-F_tp1;
    if ~isfinite(F_tp1),error('Nonfinite MUSLA objective');end
    S_tp1=update_MUSLA_S(X_tp1,A_tp1,temp_A0_tp1,S_tp1,Xkj_tp1_skl,SSij_tp1_sil,SS_tp1,Wv,Parameter);
    F_t=F_tp1;wh_time=wh_time+1;
  end
  [L_A_tp1,A_tp1,temp_A0_tp1,Y_tp1,distX_tp1,Wv,Parameter]=update_MUSLA_AY(X_tp1,Parameter,Num_iter);
  if any(~isfinite(A_tp1(:))),error('Nonfinite graph');end
  % Same undirected connected-component labeling as reference graph/conncomp.
  A=sparse((A_tp1~=0)|(A_tp1'~=0));y=zeros(N,1);component=0;
  for v=1:N
    if y(v)~=0,continue;end
    component=component+1;queue=v;y(v)=component;head=1;
    while head<=numel(queue)
      cur=queue(head);head=head+1;neighbors=find(A(cur,:));
      for next=neighbors
        if y(next)==0,y(next)=component;queue(end+1)=next;end
      end
    end
  end
  elapsed=toc(timer);
  if ~exist(output_dir,'dir'),mkdir(output_dir);end
  dlmwrite(fullfile(output_dir,'labels.csv'),y,'precision','%.0f');
  f=fopen(fullfile(output_dir,'result.json'),'w');
  fprintf(f,'{"query_seconds":%.17g,"assignment_seconds":0,"n":%d,"k":%d,"seed":%d,"components":%d,"iterations":%d}\n',elapsed,N,k,seed,component,wh_time);
  fclose(f);
end
