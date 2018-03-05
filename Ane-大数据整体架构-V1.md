# 数据存储
### hdfs
1. 存储最原始的数据条目
2. 一些计算过的中间数据
3. 一些计算完成的数据，保留，作为下一个聚合操作的数据

### hbase
以下的四张表均为在一次模拟计算某个日期下的入库数据，每次计算均会重刷新
  1.  ActiveRecord 
数据为在途的所有订单的 trace 信息，包含整条链路的。每个订单的整条链路可以采用 某个订单号进行查询。
rowKey 为 订单号+traceId (此边的traceId即为oralce的自增 id)，只做唯一性区分
  2.  ewbIndex
此为 ewb 每个订单对应的整条链路的 traceId 集合，方便可以从 ActiveRecord 表中查找订单下的整条链路。拼合成 rowKey 为 ewbNo+traceid
rowKey 为 ewbNo
  3.  siteIndex_In
此为站点进入状态下的对应的 ewb 订单，以此可以从 ewbIndex 中查找对应的 traceId.
rowkey 为 siteId
  4.  siteIndex_Out
同上，只是变为 siteid 下的出站订单

--------------------------------------------------------------------------------
**_以上的 ewbIndex, siteIndex_iN 等表均为人为构造的 索引表，以此来解决 hbase scan操作过慢的情况。相对以往依赖数据库的索引来说，较为粗暴。实际证明效率有提升。_**

### mysql
_**validate 表**_  
此表为一次模拟计算下的 延误订单计算所得，因为一次全数据输出，所以需要 mysql 加速。  
字段包括：  
start_id  
end_id  
total  
abnormal  

***


# 系统设计
此次的设计秉持一个原则，吞吐量高，实时性低，所以大面积采用 hbase 的存储。实际工业生产下，需要对热点数据进行 mysql 存储，hbase 作为非热点数据的数据仓库使用。  
实测，8亿数据针对某个日期计算，输出数据>5000万的情况下，大面积采用 hbase 情况下，全部运算完成时间大概在 20-30分钟之间。同样高速入库的方式 是采用 直接生成 hfile，bulkload 的方式。关于 bulkload 踩坑的纪要:https://www.jianshu.com/p/fe9af752864f  

以下为几部分代码计算的层次
### 预测时间计算  
      * 针对订单来说的上下游时间计算，此处有两个问题，一个是 时间最好为依据月来拆分存储 hbase, 一个是有些脏数据，导致上下游时间计算失败，采用的是直接丢弃脏数据的做法。得出的结果的格式为 a#b 20 的结果集，即为 从 a 点到 b 点的耗时
      * 针对快递点的计算，上一步即已得出了两点之间的所有数据统计，则可计算出均值或者其他。得出结果录入 hdfs 即可
      * 针对计算出的结果，再去除离群点，再重复计算上一步的操作
      * 上述结果可以直接采用 mr 录入 hbase 中

### 针对某个日期计算数据  
  1. 首先从原始数据按照选定日期为 中心点进行区间筛选，然后按照链路进行分类，确定订单的链路包含选定的日期。从而得出全部的在途订单链路
  2. 此时用这部分数据可以 得出 ewbIndex，siteIndex_In， siteIndex_Out 
  3. 将第一步得出所有数据和预测时间那儿得出的 站点到站点 时间数据进行 merge，从而在原有的链路数据上，就添加了一条站点间的预测耗时，入库即为 activeRecord
  4. 采用3步得出的 hdfs 数据，进行 validate 计算。方法，针对每条链路的离当前时间最近的那个点，即为在途的点，计算是否超时延迟。

_**上面的两个任务均需要涉及到 hadoop job 流转数据的时候，到 hdfs 中去，导致部分中间结果不要存储，导致多了 io，速度变慢。 这是 hadoop 在计算时候，不需要 dag 的缺点。所以在生产上，可能换用 spark 更佳。同时 hadoop 迭代计算很慢。**_


***


# 前端可视化
可视化文件均在 atcal 项目中。现部署于 10.10.0.136 那台机器上，依然是按照前后端分离的架构。采用了 nginx 反向代理解决了跨域问题。
nginx 需要启动才能访。登录到 10.10.0.136 机器上。直接 sudo service nginx status 看一下状态，未启动的话直接就 sudo service nginx start。原则上 nginx 是随操作系统的，开机重启会自动打开的。所以这部分无需自己去开启。  

前端代码文件位于 /var/www/html 下 ane 目录中，网站访问地址为 ：http://10.10.0.136/ane/ane/extension/BMap/doc/example.html  


***


# 后端 API

提供给可视化的web service 代码也均在 atcal 中，目录结构地址为 atcal/src/main/java/io/github/zuston/webService/ 下,  
因为整个atcal 项目大部分包含 hadoop 计算和 web service , 所以编译打包的方式不同。需要在 atcal 下的 pom.xml 的中进行更改。  
在此不赘述。现在直接编译打包的 web service 放置在 10.10.0.91 机器的 /home/hadoop/jobs/atcal.jar 上，如果只想要运行 web service 的话，直接 java -jar atcal.jar 即可运行。  

以 demond 进程运行的话，直接就 _**nohup java -jar atcal.jar &**_

均可采用脚本运行  

***

# 一键式管理运行脚本

### hadoop 运行脚本
原则上进入 hadoop 10.10.0.91 机器即可  
bash 输入 ane -h 可以看到运行的参数详情  
ane -e 2017-10-10 	#代表第一阶段  
ane -p  
ane -v				# 此三段式步骤不可以混用  

如果其中一步出错，或者是想重复运行，均不可。得按照顺序来运行。  
重置操作:	ane  -r  

### 管理
同上 atcal -h 即可看到详情  
atcal -e	#代表 关闭 hadoop .hdfs ,hbase 集群  
atcal -s   #代表 开启所有服务  
atcal -h   #帮助  