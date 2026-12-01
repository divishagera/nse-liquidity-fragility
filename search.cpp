class Solution {
public:
    bool searchMatrix(vector<vector<int>>& matrix, int target) {

        int low = 0;
        int high = matrix[0].size()-1;
        int r=0;

        
        


        while(r< matrix.size())
        {
            int lowr = 0;
            int highr = matrix.size()-1;

            while(lowr<= highr)
            {
                int midr = lowr + (highr - lowr)/2;
                if(target == matrix[midr][0]) return true;
                if(target > matrix[midr][0]) lowr = midr+1;
                else highr = midr -1;
                r = highr-1;
                // not midr
            }


            while(low <= high)
            {
                if(target > matrix[r][matrix[0].size()-1]) break;
                int mid = low + (high - low)/2;
                if(target == matrix[r][mid] ) return true;
                if (target > matrix[r][mid]) low = mid +1;
                else high = mid-1;



            }
            r++;
            low =0;
            high = matrix[0].size()-1;
           
        }
        return false;
    }
};
