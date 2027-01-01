import random
import time
if __package__:
    from .core import Engine,Worker,Cluster,LabError,integer
else:
    from core import Engine,Worker,Cluster,LabError,integer


class Replica(Worker):
    def __init__(self,*args,**kwargs):super().__init__(*args,**kwargs);self.records={};self.gossip=True
    def state(self):return dict(records=dict(self.records),gossip_enabled=self.gossip,interval_seconds=2)
    def merge_records(self,records):
        with self.lock:
            for key,record in records.items():
                old=self.records.get(key)
                if old is None or record['version_number']>old['version_number']:
                    self.records[key]=record
                    self.event('MERGE',f"{key} v{record['version_number']} {'TOMBSTONE' if record['is_tombstone'] else record['value']}")
            return dict(self.records)
    def sync(self,peer):
        remote=self.call(peer,'EXPORT')['records'];merged=self.merge_records(remote)
        self.call(peer,'IMPORT',records=merged)
        self.event('GOSSIP',f'Push-pull anti-entropy với {peer}')
        return dict(source=self.actor,target=peer,records=merged)
    def background(self):
        while True:
            time.sleep(2)
            if not self.gossip:continue
            peer=random.choice([p for p in self.peers if p!=self.actor])
            try:self.sync(peer)
            except LabError:self.event('GOSSIP_TIMEOUT',f'{peer} không phản hồi')
    def handle(self,op,data):
        if op=='CONFIG':self.gossip=bool(data['enabled']);return dict(gossip=self.gossip)
        if op=='EXPORT':
            with self.lock:return dict(records=dict(self.records))
        if op=='IMPORT':return dict(records=self.merge_records(data['records']))
        if op=='PUT':self.merge_records({data['key']:data['record']});return dict(ack=True)
        if op=='GET':
            with self.lock:return dict(record=self.records.get(data['key']))
        if op=='SYNC':
            if data['target'] not in self.peers or data['target']==self.actor:raise LabError('Chọn hai replica khác nhau.')
            return self.sync(data['target'])
        raise LabError('Operation không hợp lệ.')


class Lab(Engine):
    config=dict(number=8,title='Gossip & Quorum Key-Value Store',subtitle='5 replica TCP · Push-pull mỗi 2 giây · Tombstones',port=5108,
        scenarios=[['demo_write','01 · Ghi quorum, còn replica cũ'],['demo_delete','02 · Xóa bằng tombstone'],['demo_failure','03 · Thiếu quorum']],
        fields=[dict(name='key',label='Key',type='text',value='user1'),dict(name='value',label='Value',type='text',value='Bob'),dict(name='nr',label='Read quorum NR',type='number',value=3,min=1,max=5),dict(name='nw',label='Write quorum NW',type='number',value=3,min=1,max=5),dict(name='node',label='Replica',type='select',options=['S1','S2','S3','S4','S5']),dict(name='target',label='Peer gossip',type='select',options=['S4','S5','S1','S2','S3'])],
        actions=[['start','Khởi động'],['write','Ghi'],['read','Đọc quorum'],['delete','Xóa'],['gossip','Push-pull ngay'],['auto','Bật/tắt gossip'],['stop','Ngắt replica'],['restart','Bật lại'],['reset','Reset']],
        note='Cấu hình phải thỏa NR + NW > 5 và 2NW > 5. Một client proxy ghi tuần tự cấp version; tombstone được giữ để không làm dữ liệu xóa sống lại.')
    def __init__(self):super().__init__();self.reset()
    def reset(self):
        self.close();self.cluster=Cluster(Replica,[f'S{i}' for i in range(1,6)]);self.version=0;self.auto=True;self.events.clear();self.links=[]
    def configure(self,enabled):
        self.auto=enabled
        for p in self.cluster.actors:
            if self.cluster.online(p):self.cluster.call(p,'CONFIG',enabled=enabled)
    def quorum(self,data):
        nr=integer(data,'nr',3,low=1,high=5);nw=integer(data,'nw',3,low=1,high=5)
        if nr+nw<=5 or 2*nw<=5:raise LabError('Quorum không hợp lệ: cần NR+NW>5 và 2NW>5.')
        return nr,nw
    def write(self,key,value,nw,deleted=False):
        live=[p for p in self.cluster.actors if self.cluster.online(p)]
        if len(live)<nw:raise LabError(f'Thiếu write quorum: {len(live)}/{nw}. Không bắt đầu ghi.')
        self.version+=1;record=dict(value=None if deleted else value,version_number=self.version,is_tombstone=deleted)
        acks=[];self.links=[]
        for p in live:
            try:self.cluster.call(p,'PUT',key=key,record=record);acks.append(p)
            except LabError:continue
            if len(acks)==nw:break
        if len(acks)<nw:raise LabError('Ghi chưa đủ ACK; có thể có bản ghi một phần, chưa xác nhận thành công.')
        self.event('QUORUM_WRITE',f'{key} v{self.version}: {len(acks)}/{nw} ACK',replicas=acks,tombstone=deleted)
        return dict(key=key,record=record,acks=acks,committed=True)
    def read(self,key,nr):
        responses={}
        for p in self.cluster.actors:
            try:responses[p]=self.cluster.call(p,'GET',key=key)['record']
            except LabError:continue
            if len(responses)==nr:break
        if len(responses)<nr:raise LabError(f'Thiếu read quorum: {len(responses)}/{nr}.')
        records=[r for r in responses.values() if r]
        newest=max(records,key=lambda r:r['version_number']) if records else None
        return dict(key=key,responses=responses,record=newest,value=None if newest is None or newest['is_tombstone'] else newest['value'],deleted=bool(newest and newest['is_tombstone']))
    def action(self,action,data):
        if action=='reset':self.reset();return dict(message='Đã reset replica và version trong RAM.')
        if action=='start':self.cluster.start_all();return dict(message='5 replica đã chạy; gossip tự động mỗi 2 giây.')
        if action in ['demo_write','demo_delete','demo_failure']:
            self.reset();self.cluster.start_all();self.configure(False)
            first=self.write('user1','Bob',3)
            if action=='demo_write':return dict(message='Chỉ S1,S2,S3 có Bob v1. Gossip đang tạm dừng để quan sát.',write=first,read=self.read('user1',3))
            if action=='demo_delete':
                deletion=self.write('user1',None,3,True)
                self.cluster.call('S1','SYNC',target='S4');self.cluster.call('S4','SYNC',target='S5')
                return dict(message='Tombstone v2 thắng Bob v1; S4 và S5 không làm key sống lại.',deletion=deletion,read=self.read('user1',3))
            for p in ['S3','S4','S5']:self.cluster.stop(p)
            try:self.write('user1','New',3)
            except LabError as exc:return dict(rejected=True,reason=str(exc),online=2,required=3)
        if action=='auto':self.configure(not self.auto);return dict(gossip_enabled=self.auto)
        node=self.check_actor(data.get('node','S1'))
        if action=='stop':self.cluster.stop(node);return dict(message=f'{node} đã offline.')
        if action=='restart':self.cluster.start(node);self.cluster.call(node,'CONFIG',enabled=self.auto);return dict(message=f'{node} trở lại với RAM trống; gossip sẽ cập nhật khi bật.')
        if action=='gossip':
            target=self.check_actor(data.get('target','S4'));result=self.cluster.call(node,'SYNC',target=target)
            self.links=[dict(source=node,target=target,label='push-pull')];return result
        nr,nw=self.quorum(data);key=data.get('key','user1')
        if not isinstance(key,str) or not 1<=len(key)<=60:raise LabError('Key phải có 1–60 ký tự.')
        if action in ['write','delete']:
            value=data.get('value','Bob')
            if not isinstance(value,str) or len(value)>500:raise LabError('Value tối đa 500 ký tự.')
            return self.write(key,value,nw,action=='delete')
        if action=='read':return self.read(key,nr)
        raise LabError('Thao tác không hợp lệ.')
